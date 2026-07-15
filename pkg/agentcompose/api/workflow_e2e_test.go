package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/storage/configstore"
	"agent-compose/pkg/workflows"
	agentcomposev2 "agent-compose/proto/agentcompose/v2"
	"agent-compose/proto/agentcompose/v2/agentcomposev2connect"
)

func TestWorkflowConnectE2EPrimaryChainEventsAndStop(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowE2EStore(t)
	for _, id := range []string{"analysis-agent", "notification-agent"} {
		if _, err := store.CreateAgentDefinition(ctx, domain.AgentDefinition{ID: id, Name: id, Enabled: true, Provider: "codex", ConfigJSON: `{}`}); err != nil {
			t.Fatalf("CreateAgentDefinition(%s) error = %v", id, err)
		}
	}
	actions := workflows.NewActionRegistry()
	action := &workflowE2EActionProvider{}
	if err := actions.Register("mock", action); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	agents := &workflowE2EAgentInvoker{}
	catalog := workflows.NewBuiltinNodeCatalog()
	expressions, err := workflows.NewExpressionEnvironment()
	if err != nil {
		t.Fatalf("NewExpressionEnvironment() error = %v", err)
	}
	executors, err := workflows.NewBuiltinExecutorRegistry(workflows.BuiltinExecutorDependencies{
		Expressions: expressions,
		Agents:      agents,
		Commands:    workflowE2ECommandInvoker{},
		Actions:     actions,
	})
	if err != nil {
		t.Fatalf("NewBuiltinExecutorRegistry() error = %v", err)
	}
	artifacts, err := workflows.NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore() error = %v", err)
	}
	hub := workflows.NewEventHub()
	controller, err := workflows.NewController(store, executors, catalog, expressions, artifacts, hub, nil, workflows.ControllerConfig{
		WorkerCount: 2, PollInterval: time.Millisecond, LeaseDuration: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewController() error = %v", err)
	}
	definitions, err := workflows.NewDefinitionService(store, catalog, actions)
	if err != nil {
		t.Fatalf("NewDefinitionService() error = %v", err)
	}
	workflowClient, runClient, closeServer := newWorkflowE2EClients(t, definitions, controller, store, hub)
	defer closeServer()

	protoSpec, err := WorkflowSpecToProto(workflowE2ESpec())
	if err != nil {
		t.Fatalf("WorkflowSpecToProto() error = %v", err)
	}
	created, err := workflowClient.CreateWorkflow(ctx, connect.NewRequest(&agentcomposev2.CreateWorkflowRequest{Spec: protoSpec, ClientRequestId: "e2e-create"}))
	if err != nil || !created.Msg.GetCreated() || created.Msg.GetWorkflow().GetDraft() == nil {
		t.Fatalf("CreateWorkflow() response=%#v error=%v", created, err)
	}
	workflowID := created.Msg.GetWorkflow().GetSummary().GetWorkflowId()
	draftHash := created.Msg.GetWorkflow().GetDraft().GetSpecHash()
	validated, err := workflowClient.ValidateWorkflowDraft(ctx, connect.NewRequest(&agentcomposev2.ValidateWorkflowDraftRequest{WorkflowId: workflowID}))
	if err != nil || !validated.Msg.GetValid() {
		t.Fatalf("ValidateWorkflowDraft() response=%s error=%v", validated.Msg, err)
	}
	published, err := workflowClient.PublishWorkflow(ctx, connect.NewRequest(&agentcomposev2.PublishWorkflowRequest{WorkflowId: workflowID, ExpectedSpecHash: draftHash}))
	if err != nil || !published.Msg.GetPublished() || published.Msg.GetRevision().GetRevision() != 1 {
		t.Fatalf("PublishWorkflow() response=%#v error=%v", published, err)
	}
	input, err := workflowJSONToValue(`{"incident":"disk full"}`)
	if err != nil {
		t.Fatalf("workflowJSONToValue() error = %v", err)
	}
	started, err := runClient.StartWorkflowRun(ctx, connect.NewRequest(&agentcomposev2.StartWorkflowRunRequest{
		WorkflowId: workflowID, TriggerNodeId: "trigger", Input: input, ClientRequestId: "e2e-run-1",
	}))
	if err != nil || !started.Msg.GetStarted() {
		t.Fatalf("StartWorkflowRun() response=%#v error=%v", started, err)
	}
	runID := started.Msg.GetRun().GetRunId()
	finished := driveWorkflowE2EThroughAPI(t, ctx, controller, runClient, runID)
	if finished.GetStatus() != agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_SUCCEEDED || action.callCount() != 1 {
		t.Fatalf("finished run=%#v action calls=%d", finished, action.callCount())
	}
	node, err := runClient.GetWorkflowNodeRun(ctx, connect.NewRequest(&agentcomposev2.GetWorkflowNodeRunRequest{RunId: runID, NodeId: "action"}))
	if err != nil || node.Msg.GetNodeRun().GetStatus() != agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_SUCCEEDED || len(node.Msg.GetAttempts()) != 1 {
		t.Fatalf("GetWorkflowNodeRun() response=%#v error=%v", node, err)
	}
	stream, err := runClient.FollowWorkflowRunEvents(ctx, connect.NewRequest(&agentcomposev2.FollowWorkflowRunEventsRequest{RunId: runID, Follow: false}))
	if err != nil {
		t.Fatalf("FollowWorkflowRunEvents() error = %v", err)
	}
	var sequences []uint64
	for stream.Receive() {
		sequences = append(sequences, stream.Msg().GetSequence())
	}
	if err := stream.Err(); err != nil || len(sequences) == 0 {
		t.Fatalf("event sequences=%#v error=%v", sequences, err)
	}
	after := sequences[len(sequences)/2]
	resumed, err := runClient.FollowWorkflowRunEvents(ctx, connect.NewRequest(&agentcomposev2.FollowWorkflowRunEventsRequest{RunId: runID, AfterSequence: after, Follow: false}))
	if err != nil {
		t.Fatalf("resumed FollowWorkflowRunEvents() error = %v", err)
	}
	for resumed.Receive() {
		if resumed.Msg().GetSequence() <= after {
			t.Fatalf("resumed event sequence = %d, after = %d", resumed.Msg().GetSequence(), after)
		}
	}
	if err := resumed.Err(); err != nil {
		t.Fatalf("resumed stream error = %v", err)
	}

	// Exercise public stop while a notification Agent is actively blocked.
	agents.setBlocking(true)
	second, err := runClient.StartWorkflowRun(ctx, connect.NewRequest(&agentcomposev2.StartWorkflowRunRequest{
		WorkflowId: workflowID, TriggerNodeId: "trigger", Input: input, ClientRequestId: "e2e-run-stop",
	}))
	if err != nil {
		t.Fatalf("second StartWorkflowRun() error = %v", err)
	}
	for range 4 {
		if worked, processErr := controller.ProcessOnce(ctx, "e2e-stop-setup"); processErr != nil || !worked {
			t.Fatalf("stop setup ProcessOnce() worked=%v error=%v", worked, processErr)
		}
	}
	activeDone := make(chan error, 1)
	go func() {
		_, processErr := controller.ProcessOnce(ctx, "e2e-stop-active")
		activeDone <- processErr
	}()
	select {
	case <-agents.blockStarted:
	case <-time.After(time.Second):
		t.Fatal("blocking notification Agent did not start")
	}
	stopped, err := runClient.StopWorkflowRun(ctx, connect.NewRequest(&agentcomposev2.StopWorkflowRunRequest{RunId: second.Msg.GetRun().GetRunId(), Reason: "E2E stop"}))
	if err != nil || !stopped.Msg.GetStopRequested() {
		t.Fatalf("StopWorkflowRun() response=%#v error=%v", stopped, err)
	}
	select {
	case err := <-activeDone:
		if err != nil {
			t.Fatalf("active ProcessOnce() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("active ProcessOnce() did not stop")
	}
	stoppedRun, err := runClient.GetWorkflowRun(ctx, connect.NewRequest(&agentcomposev2.GetWorkflowRunRequest{RunId: second.Msg.GetRun().GetRunId()}))
	if err != nil || stoppedRun.Msg.GetRun().GetSummary().GetStatus() != agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_CANCELED {
		t.Fatalf("stopped run=%#v error=%v", stoppedRun, err)
	}
}

func newWorkflowE2EStore(t *testing.T) *configstore.ConfigStore {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "workflow-e2e.db"))
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	store := configstore.FromDB(db)
	if err := store.InitSchema(context.Background()); err != nil {
		t.Fatalf("InitSchema() error = %v", err)
	}
	return store
}

func newWorkflowE2EClients(t *testing.T, definitions *workflows.DefinitionService, controller *workflows.Controller, store *configstore.ConfigStore, hub *workflows.EventHub) (agentcomposev2connect.WorkflowServiceClient, agentcomposev2connect.WorkflowRunServiceClient, func()) {
	t.Helper()
	mux := http.NewServeMux()
	workflowPath, workflowHandler := agentcomposev2connect.NewWorkflowServiceHandler(NewWorkflowHandler(definitions))
	mux.Handle(workflowPath, workflowHandler)
	runPath, runHandler := agentcomposev2connect.NewWorkflowRunServiceHandler(NewWorkflowRunHandler(controller, store, hub))
	mux.Handle(runPath, runHandler)
	server := httptest.NewServer(mux)
	return agentcomposev2connect.NewWorkflowServiceClient(server.Client(), server.URL), agentcomposev2connect.NewWorkflowRunServiceClient(server.Client(), server.URL), server.Close
}

func driveWorkflowE2EThroughAPI(t *testing.T, ctx context.Context, controller *workflows.Controller, client agentcomposev2connect.WorkflowRunServiceClient, runID string) *agentcomposev2.WorkflowRun {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		response, err := client.GetWorkflowRun(ctx, connect.NewRequest(&agentcomposev2.GetWorkflowRunRequest{RunId: runID}))
		if err != nil {
			t.Fatalf("GetWorkflowRun() error = %v", err)
		}
		run := response.Msg.GetRun().GetSummary()
		if run.GetStatus() == agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_SUCCEEDED || run.GetStatus() == agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_FAILED || run.GetStatus() == agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_CANCELED {
			return run
		}
		worked, err := controller.ProcessOnce(ctx, "connect-e2e")
		if err != nil {
			t.Fatalf("ProcessOnce() error = %v", err)
		}
		if !worked {
			time.Sleep(time.Millisecond)
		}
	}
	t.Fatalf("workflow run %s did not finish", runID)
	return nil
}

func workflowE2ESpec() workflows.WorkflowSpec {
	return workflows.WorkflowSpec{
		Name: "Connect E2E",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "command", Type: workflows.NodeTypeCommand, Config: json.RawMessage(`{"command":"collect"}`)},
			{ID: "analysis", Type: workflows.NodeTypeAgent, Config: json.RawMessage(`{"agent_definition_id":"analysis-agent"}`)},
			{ID: "condition", Type: workflows.NodeTypeCondition, Config: json.RawMessage(`{"expression":"nodes.analysis.score > 0.8"}`)},
			{ID: "notify", Type: workflows.NodeTypeAgent, Config: json.RawMessage(`{"agent_definition_id":"notification-agent","prompt":"notify"}`)},
			{ID: "action", Type: workflows.NodeTypeAction, Config: json.RawMessage(`{"provider":"mock","action":"send"}`)},
		},
		Edges: []workflows.EdgeSpec{
			{ID: "trigger-command", SourceNodeID: "trigger", TargetNodeID: "command"},
			{ID: "command-analysis", SourceNodeID: "command", TargetNodeID: "analysis"},
			{ID: "analysis-condition", SourceNodeID: "analysis", TargetNodeID: "condition"},
			{ID: "condition-notify", SourceNodeID: "condition", TargetNodeID: "notify", Condition: "nodes.condition.result == true"},
			{ID: "notify-action", SourceNodeID: "notify", TargetNodeID: "action"},
		},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
}

type workflowE2ECommandInvoker struct{}

func (workflowE2ECommandInvoker) InvokeCommand(context.Context, workflows.CommandInvocationRequest) (workflows.CommandInvocationResult, error) {
	return workflows.CommandInvocationResult{Stdout: "facts", Output: "facts", Success: true}, nil
}

type workflowE2EAgentInvoker struct {
	mu               sync.Mutex
	block            bool
	blockStarted     chan struct{}
	blockStartedOnce sync.Once
}

func (i *workflowE2EAgentInvoker) setBlocking(value bool) {
	i.mu.Lock()
	i.block = value
	i.blockStarted = make(chan struct{})
	i.blockStartedOnce = sync.Once{}
	i.mu.Unlock()
}

func (i *workflowE2EAgentInvoker) InvokeAgent(ctx context.Context, request workflows.AgentInvocationRequest) (workflows.AgentInvocationResult, error) {
	if request.AgentDefinitionID == "analysis-agent" {
		return workflows.AgentInvocationResult{Text: `{"score":0.95}`, JSON: map[string]any{"score": 0.95}}, nil
	}
	i.mu.Lock()
	block := i.block
	started := i.blockStarted
	i.mu.Unlock()
	if block {
		i.blockStartedOnce.Do(func() { close(started) })
		<-ctx.Done()
		return workflows.AgentInvocationResult{}, ctx.Err()
	}
	return workflows.AgentInvocationResult{Text: `{"notified":true}`, JSON: map[string]any{"notified": true}}, nil
}

type workflowE2EActionProvider struct {
	mu    sync.Mutex
	calls int
}

func (p *workflowE2EActionProvider) ExecuteAction(context.Context, workflows.ActionRequest) (any, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	return map[string]any{"sent": true}, nil
}

func (p *workflowE2EActionProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

var _ workflows.CommandInvoker = workflowE2ECommandInvoker{}
var _ workflows.AgentInvoker = (*workflowE2EAgentInvoker)(nil)
var _ workflows.ActionProvider = (*workflowE2EActionProvider)(nil)
