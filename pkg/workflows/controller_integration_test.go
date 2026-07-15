package workflows_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/storage/configstore"
	"agent-compose/pkg/workflows"
)

func TestControllerExecutesCommandAgentConditionNotificationAction(t *testing.T) {
	tests := []struct {
		name            string
		score           float64
		wantNotifyCalls int
		wantActionCalls int
		wantSkipped     bool
	}{
		{name: "condition true", score: 0.91, wantNotifyCalls: 1, wantActionCalls: 1},
		{name: "condition false", score: 0.25, wantSkipped: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			store := newDefinitionServiceStore(t)
			createWorkflowAgent(t, store, "analysis-agent")
			createWorkflowAgent(t, store, "notification-agent")
			agents := &controllerAgentInvoker{score: test.score}
			commands := &controllerCommandInvoker{}
			actions := workflows.NewActionRegistry()
			action := &controllerActionProvider{}
			if err := actions.Register("mock", action); err != nil {
				t.Fatalf("Register() error = %v", err)
			}
			harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{
				Agents: agents, Commands: commands, LLM: &controllerLLMInvoker{}, Actions: actions,
			}, actions)
			spec := primaryControllerWorkflowSpec()
			workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)

			started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{
				WorkflowID: workflowID, TriggerNodeID: "trigger", Input: map[string]any{"incident": "disk full"}, ClientRequestID: "primary-1",
			})
			if err != nil || !started.Started {
				t.Fatalf("StartWorkflowRun() result=%#v error=%v", started, err)
			}
			// Idempotency is resolved before live workflow/agent state is consulted.
			agent, err := store.GetAgentDefinition(ctx, "analysis-agent")
			if err != nil {
				t.Fatalf("GetAgentDefinition() error = %v", err)
			}
			agent.Enabled = false
			if _, err := store.UpdateAgentDefinition(ctx, agent); err != nil {
				t.Fatalf("UpdateAgentDefinition() error = %v", err)
			}
			deduplicated, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{
				WorkflowID: workflowID, TriggerNodeID: "trigger", Input: map[string]any{"different": true}, ClientRequestID: "primary-1",
			})
			if err != nil || !deduplicated.Deduplicated || deduplicated.Run.ID != started.Run.ID {
				t.Fatalf("deduplicated StartWorkflowRun() result=%#v error=%v", deduplicated, err)
			}
			var frozen map[string]domain.AgentDefinition
			if err := json.Unmarshal([]byte(started.Run.FrozenAgentsJSON), &frozen); err != nil || !frozen["analysis-agent"].Enabled {
				t.Fatalf("frozen agents = %#v error=%v", frozen, err)
			}

			finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
			if finished.Status != workflows.RunStatusSucceeded {
				t.Fatalf("run = %#v", finished)
			}
			if commands.calls != 1 {
				t.Fatalf("command calls = %d", commands.calls)
			}
			if got := agents.callsFor("notification-agent"); got != test.wantNotifyCalls {
				t.Fatalf("notification calls = %d, want %d", got, test.wantNotifyCalls)
			}
			if got := action.callCount(); got != test.wantActionCalls {
				t.Fatalf("action calls = %d, want %d", got, test.wantActionCalls)
			}
			detail, err := harness.controller.GetWorkflowRun(ctx, started.Run.ID, true)
			if err != nil {
				t.Fatalf("GetWorkflowRun() error = %v", err)
			}
			statuses := controllerNodeStatuses(detail.NodeRuns)
			if statuses["trigger"] != workflows.NodeStatusSucceeded || statuses["command"] != workflows.NodeStatusSucceeded || statuses["analysis"] != workflows.NodeStatusSucceeded || statuses["condition"] != workflows.NodeStatusSucceeded {
				t.Fatalf("node statuses = %#v", statuses)
			}
			if test.wantSkipped {
				if statuses["notify"] != workflows.NodeStatusSkipped || statuses["action"] != workflows.NodeStatusSkipped {
					t.Fatalf("false branch statuses = %#v", statuses)
				}
			} else if statuses["notify"] != workflows.NodeStatusSucceeded || statuses["action"] != workflows.NodeStatusSucceeded {
				t.Fatalf("true branch statuses = %#v", statuses)
			}
			events, err := store.ListWorkflowRunEvents(ctx, started.Run.ID, 0, 100)
			if err != nil || len(events) < len(spec.Nodes)*2 {
				t.Fatalf("run events = %#v error=%v", events, err)
			}
		})
	}
}

func TestControllerFansOutAndWaitsForParallelJoin(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	createWorkflowAgent(t, store, "left-agent")
	createWorkflowAgent(t, store, "right-agent")
	agents := &controllerAgentInvoker{}
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{Agents: agents}, workflows.NewActionRegistry())
	spec := workflows.WorkflowSpec{
		Name: "parallel join",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "left", Type: workflows.NodeTypeAgent, Config: json.RawMessage(`{"agent_definition_id":"left-agent","prompt":"left"}`)},
			{ID: "right", Type: workflows.NodeTypeAgent, Config: json.RawMessage(`{"agent_definition_id":"right-agent","prompt":"right"}`)},
			{ID: "join", Type: workflows.NodeTypeJSONTransform, Config: json.RawMessage(`{"expression":"{\"left\": nodes.left.text, \"right\": nodes.right.text}"}`)},
		},
		Edges: []workflows.EdgeSpec{
			{ID: "trigger-left", SourceNodeID: "trigger", TargetNodeID: "left"},
			{ID: "trigger-right", SourceNodeID: "trigger", TargetNodeID: "right"},
			{ID: "left-join", SourceNodeID: "left", TargetNodeID: "join"},
			{ID: "right-join", SourceNodeID: "right", TargetNodeID: "join"},
		},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
		Settings: workflows.WorkflowSettings{ConcurrencyPolicy: workflows.WorkflowConcurrencyParallel, MaxParallelNodes: 4},
	}
	workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
	started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger", Input: map[string]any{}})
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	if worked, err := harness.controller.ProcessOnce(ctx, "parallel-worker"); err != nil || !worked {
		t.Fatalf("trigger ProcessOnce() worked=%v error=%v", worked, err)
	}
	detail, err := harness.controller.GetWorkflowRun(ctx, started.Run.ID, true)
	if err != nil {
		t.Fatalf("GetWorkflowRun() error = %v", err)
	}
	statuses := controllerNodeStatuses(detail.NodeRuns)
	if statuses["left"] != workflows.NodeStatusReady || statuses["right"] != workflows.NodeStatusReady || statuses["join"] != workflows.NodeStatusBlocked {
		t.Fatalf("fan-out statuses = %#v", statuses)
	}
	if worked, err := harness.controller.ProcessOnce(ctx, "left-worker"); err != nil || !worked {
		t.Fatalf("left ProcessOnce() worked=%v error=%v", worked, err)
	}
	detail, _ = harness.controller.GetWorkflowRun(ctx, started.Run.ID, true)
	statuses = controllerNodeStatuses(detail.NodeRuns)
	if statuses["join"] != workflows.NodeStatusBlocked {
		t.Fatalf("join ran before both branches: %#v", statuses)
	}
	if worked, err := harness.controller.ProcessOnce(ctx, "right-worker"); err != nil || !worked {
		t.Fatalf("right ProcessOnce() worked=%v error=%v", worked, err)
	}
	detail, _ = harness.controller.GetWorkflowRun(ctx, started.Run.ID, true)
	statuses = controllerNodeStatuses(detail.NodeRuns)
	if statuses["join"] != workflows.NodeStatusReady {
		t.Fatalf("join not ready after both branches: %#v", statuses)
	}
	finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
	if finished.Status != workflows.RunStatusSucceeded {
		t.Fatalf("run = %#v", finished)
	}
}

func TestControllerRecoveryPropagatesPersistedNodeResult(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{LLM: &controllerLLMInvoker{}}, workflows.NewActionRegistry())
	spec := workflows.WorkflowSpec{
		Name: "persisted result recovery",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "llm", Type: workflows.NodeTypeLLM, Config: json.RawMessage(`{"prompt":"done"}`)},
			{ID: "after", Type: workflows.NodeTypeJSONTransform, Config: json.RawMessage(`{"expression":"nodes.llm.text"}`)},
		},
		Edges:    []workflows.EdgeSpec{{ID: "trigger-llm", SourceNodeID: "trigger", TargetNodeID: "llm"}, {ID: "llm-after", SourceNodeID: "llm", TargetNodeID: "after"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
	workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
	started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	if worked, err := harness.controller.ProcessOnce(ctx, "trigger-worker"); err != nil || !worked {
		t.Fatalf("trigger ProcessOnce() worked=%v error=%v", worked, err)
	}
	now := time.Now().UTC()
	_, attempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-before-crash", now, now.Add(time.Minute))
	if err != nil || !claimed || attempt.NodeID != "llm" {
		t.Fatalf("ClaimReadyWorkflowNode() attempt=%#v claimed=%v error=%v", attempt, claimed, err)
	}
	attempt.Status = workflows.AttemptStatusSucceeded
	attempt.OutputJSON = `{"text":"persisted"}`
	attempt.RawOutput = "persisted"
	attempt.CompletedAt = time.Now().UTC()
	if _, completed, err := store.CompleteWorkflowNodeAttempt(ctx, attempt, workflows.NodeStatusSucceeded, "", time.Time{}); err != nil || !completed {
		t.Fatalf("CompleteWorkflowNodeAttempt() completed=%v error=%v", completed, err)
	}
	// Simulate daemon restart after the result transaction but before graph
	// propagation. Recover must make the downstream node ready.
	if err := harness.controller.Recover(ctx); err != nil {
		t.Fatalf("Recover() error = %v", err)
	}
	after, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "after")
	if err != nil || after.NodeRun.Status != workflows.NodeStatusReady {
		t.Fatalf("downstream after recovery=%#v error=%v", after.NodeRun, err)
	}
	finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
	if finished.Status != workflows.RunStatusSucceeded {
		t.Fatalf("run = %#v", finished)
	}
}

func TestControllerRetriesAndContinuesExplicitFailure(t *testing.T) {
	t.Run("retry safe LLM", func(t *testing.T) {
		ctx := context.Background()
		store := newDefinitionServiceStore(t)
		llm := &controllerLLMInvoker{failures: 1}
		harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{LLM: llm}, workflows.NewActionRegistry())
		spec := workflows.WorkflowSpec{
			Name: "retry",
			Nodes: []workflows.NodeSpec{
				{ID: "trigger", Type: workflows.NodeTypeManual},
				{ID: "llm", Type: workflows.NodeTypeLLM, Config: json.RawMessage(`{"prompt":"retry"}`), Retry: workflows.RetryPolicy{MaxAttempts: 2, InitialBackoffMs: 1, MaxBackoffMs: 1, Multiplier: 1}},
			},
			Edges:    []workflows.EdgeSpec{{ID: "trigger-llm", SourceNodeID: "trigger", TargetNodeID: "llm"}},
			Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
		}
		workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
		started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
		if err != nil {
			t.Fatalf("StartWorkflowRun() error = %v", err)
		}
		finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
		if finished.Status != workflows.RunStatusSucceeded || llm.callCount() != 2 {
			t.Fatalf("run=%#v llm calls=%d", finished, llm.callCount())
		}
		node, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "llm")
		if err != nil || len(node.Attempts) != 2 || node.Attempts[0].Status != workflows.AttemptStatusFailed || node.Attempts[1].Status != workflows.AttemptStatusSucceeded {
			t.Fatalf("node detail=%#v error=%v", node, err)
		}
	})

	t.Run("continue on error", func(t *testing.T) {
		ctx := context.Background()
		store := newDefinitionServiceStore(t)
		commands := &controllerCommandInvoker{fail: true}
		harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{Commands: commands}, workflows.NewActionRegistry())
		spec := workflows.WorkflowSpec{
			Name: "continue",
			Nodes: []workflows.NodeSpec{
				{ID: "trigger", Type: workflows.NodeTypeManual},
				{ID: "command", Type: workflows.NodeTypeCommand, Config: json.RawMessage(`{"command":"false"}`), FailurePolicy: workflows.NodeFailurePolicyContinue},
				{ID: "after", Type: workflows.NodeTypeLog},
			},
			Edges:    []workflows.EdgeSpec{{ID: "trigger-command", SourceNodeID: "trigger", TargetNodeID: "command"}, {ID: "command-after", SourceNodeID: "command", TargetNodeID: "after"}},
			Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
		}
		workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
		started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
		if err != nil {
			t.Fatalf("StartWorkflowRun() error = %v", err)
		}
		finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
		if finished.Status != workflows.RunStatusSucceeded || finished.FailedNodeCount != 1 {
			t.Fatalf("run = %#v", finished)
		}
		detail, _ := harness.controller.GetWorkflowRun(ctx, started.Run.ID, true)
		statuses := controllerNodeStatuses(detail.NodeRuns)
		if statuses["command"] != workflows.NodeStatusFailed || statuses["after"] != workflows.NodeStatusSucceeded {
			t.Fatalf("statuses = %#v", statuses)
		}
	})
}

func TestControllerRejectsUnpublishedWorkflow(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{}, workflows.NewActionRegistry())
	detail, _, _, err := harness.definitions.CreateWorkflow(ctx, basicWorkflowSpec("draft only"), "")
	if err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}
	if _, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: detail.Workflow.ID, TriggerNodeID: "trigger"}); err == nil {
		t.Fatal("StartWorkflowRun(unpublished) error = nil")
	}
}

func TestControllerStopCancelsActiveAttemptAndConverges(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	blocking := &blockingControllerLLMInvoker{started: make(chan struct{})}
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{LLM: blocking}, workflows.NewActionRegistry())
	workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, simpleLLMWorkflowSpec("cancel", workflows.RetryPolicy{}))
	started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	if worked, err := harness.controller.ProcessOnce(ctx, "trigger-worker"); err != nil || !worked {
		t.Fatalf("trigger ProcessOnce() worked=%v error=%v", worked, err)
	}
	processDone := make(chan error, 1)
	go func() {
		_, processErr := harness.controller.ProcessOnce(ctx, "blocking-worker")
		processDone <- processErr
	}()
	select {
	case <-blocking.started:
	case <-time.After(time.Second):
		t.Fatal("LLM executor did not start")
	}
	stopping, requested, err := harness.controller.RequestStop(ctx, started.Run.ID, "operator stop")
	if err != nil || !requested || stopping.Status != workflows.RunStatusCanceling && stopping.Status != workflows.RunStatusCanceled {
		t.Fatalf("RequestStop() run=%#v requested=%v error=%v", stopping, requested, err)
	}
	select {
	case err := <-processDone:
		if err != nil {
			t.Fatalf("blocking ProcessOnce() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocking ProcessOnce() did not return")
	}
	finished, err := harness.controller.GetWorkflowRun(ctx, started.Run.ID, true)
	if err != nil || finished.Run.Status != workflows.RunStatusCanceled || finished.Run.CancelReason != "operator stop" {
		t.Fatalf("canceled run=%#v error=%v", finished.Run, err)
	}
	statuses := controllerNodeStatuses(finished.NodeRuns)
	if statuses["llm"] != workflows.NodeStatusCanceled {
		t.Fatalf("node statuses = %#v", statuses)
	}
}

func TestControllerRecoversExpiredAttemptsSafely(t *testing.T) {
	t.Run("safe node is retried", func(t *testing.T) {
		ctx := context.Background()
		store := newDefinitionServiceStore(t)
		llm := &controllerLLMInvoker{}
		harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{LLM: llm}, workflows.NewActionRegistry())
		spec := simpleLLMWorkflowSpec("safe recovery", workflows.RetryPolicy{MaxAttempts: 2, InitialBackoffMs: 1, MaxBackoffMs: 1, Multiplier: 1})
		workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
		started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
		if err != nil {
			t.Fatalf("StartWorkflowRun() error = %v", err)
		}
		if worked, err := harness.controller.ProcessOnce(ctx, "trigger-worker"); err != nil || !worked {
			t.Fatalf("trigger ProcessOnce() worked=%v error=%v", worked, err)
		}
		now := time.Now().UTC()
		_, claimedAttempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "dead-worker", now, now.Add(5*time.Millisecond))
		if err != nil || !claimed || claimedAttempt.NodeID != "llm" {
			t.Fatalf("ClaimReadyWorkflowNode() attempt=%#v claimed=%v error=%v", claimedAttempt, claimed, err)
		}
		time.Sleep(10 * time.Millisecond)
		if err := harness.controller.Recover(ctx); err != nil {
			t.Fatalf("Recover() error = %v", err)
		}
		finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
		if finished.Status != workflows.RunStatusSucceeded || llm.callCount() != 1 {
			t.Fatalf("run=%#v live LLM calls=%d", finished, llm.callCount())
		}
		node, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "llm")
		if err != nil || len(node.Attempts) != 2 || node.Attempts[0].Status != workflows.AttemptStatusInterrupted || node.Attempts[1].Status != workflows.AttemptStatusSucceeded {
			t.Fatalf("node detail=%#v error=%v", node, err)
		}
	})

	t.Run("side effect outcome is unknown and not retried", func(t *testing.T) {
		ctx := context.Background()
		store := newDefinitionServiceStore(t)
		actions := workflows.NewActionRegistry()
		action := &controllerActionProvider{}
		if err := actions.Register("mock", action); err != nil {
			t.Fatalf("Register() error = %v", err)
		}
		harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{Actions: actions}, actions)
		spec := workflows.WorkflowSpec{
			Name: "side effect recovery",
			Nodes: []workflows.NodeSpec{
				{ID: "trigger", Type: workflows.NodeTypeManual},
				{ID: "action", Type: workflows.NodeTypeAction, Config: json.RawMessage(`{"provider":"mock","action":"send"}`), Retry: workflows.RetryPolicy{MaxAttempts: 2}},
			},
			Edges:    []workflows.EdgeSpec{{ID: "trigger-action", SourceNodeID: "trigger", TargetNodeID: "action"}},
			Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
		}
		workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
		started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
		if err != nil {
			t.Fatalf("StartWorkflowRun() error = %v", err)
		}
		if worked, err := harness.controller.ProcessOnce(ctx, "trigger-worker"); err != nil || !worked {
			t.Fatalf("trigger ProcessOnce() worked=%v error=%v", worked, err)
		}
		now := time.Now().UTC()
		_, claimedAttempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "dead-side-effect-worker", now, now.Add(5*time.Millisecond))
		if err != nil || !claimed {
			t.Fatalf("ClaimReadyWorkflowNode() attempt=%#v claimed=%v error=%v", claimedAttempt, claimed, err)
		}
		time.Sleep(10 * time.Millisecond)
		if err := harness.controller.Recover(ctx); err != nil {
			t.Fatalf("Recover() error = %v", err)
		}
		finished, err := harness.controller.GetWorkflowRun(ctx, started.Run.ID, false)
		if err != nil || finished.Run.Status != workflows.RunStatusFailed || action.callCount() != 0 {
			t.Fatalf("run=%#v action calls=%d error=%v", finished.Run, action.callCount(), err)
		}
		node, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "action")
		if err != nil || len(node.Attempts) != 1 || node.Attempts[0].Status != workflows.AttemptStatusUnknown || !strings.Contains(node.Attempts[0].Error, "outcome is unknown") {
			t.Fatalf("node detail=%#v error=%v", node, err)
		}
	})
}

func TestControllerLoadsLargeArtifactForDownstreamCEL(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	largeText := strings.Repeat("x", workflows.MaxInlineWorkflowOutputBytes+128)
	llm := &controllerLLMInvoker{output: map[string]any{"text": largeText}}
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{LLM: llm}, workflows.NewActionRegistry())
	spec := workflows.WorkflowSpec{
		Name: "large output",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "llm", Type: workflows.NodeTypeLLM, Config: json.RawMessage(`{"prompt":"large"}`)},
			{ID: "size", Type: workflows.NodeTypeJSONTransform, Config: json.RawMessage(`{"expression":"nodes.llm.text.size()"}`)},
		},
		Edges:    []workflows.EdgeSpec{{ID: "trigger-llm", SourceNodeID: "trigger", TargetNodeID: "llm"}, {ID: "llm-size", SourceNodeID: "llm", TargetNodeID: "size"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
	workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
	started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
	if finished.Status != workflows.RunStatusSucceeded {
		t.Fatalf("run = %#v", finished)
	}
	llmNode, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "llm")
	if err != nil || llmNode.NodeRun.ArtifactRef == "" || len(llmNode.NodeRun.OutputJSON) >= workflows.MaxInlineWorkflowOutputBytes {
		t.Fatalf("large node=%#v error=%v", llmNode.NodeRun, err)
	}
	sizeNode, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "size")
	if err != nil {
		t.Fatalf("GetWorkflowNodeRun(size) error = %v", err)
	}
	var size float64
	if err := json.Unmarshal([]byte(sizeNode.NodeRun.OutputJSON), &size); err != nil || int(size) != len(largeText) {
		t.Fatalf("size output=%s decoded=%v error=%v", sizeNode.NodeRun.OutputJSON, size, err)
	}
}

func TestControllerPersistsLargeRunNodeAndAttemptInputs(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	actions := workflows.NewActionRegistry()
	action := &controllerActionProvider{}
	if err := actions.Register("mock", action); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{Actions: actions}, actions)
	spec := workflows.WorkflowSpec{
		Name: "large input",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "action", Type: workflows.NodeTypeAction, Config: json.RawMessage(`{"provider":"mock","action":"inspect"}`)},
		},
		Edges:    []workflows.EdgeSpec{{ID: "trigger-action", SourceNodeID: "trigger", TargetNodeID: "action"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
	workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
	payload := strings.Repeat("large-input-", workflows.MaxInlineWorkflowJSONBytes/len("large-input-")+128)
	started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{
		WorkflowID: workflowID, TriggerNodeID: "trigger", Input: map[string]any{"payload": payload},
	})
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	if started.Run.InputArtifactRef == "" || len(started.Run.InputJSON) > workflows.MaxInlineWorkflowJSONBytes {
		t.Fatalf("started run input = %#v", started.Run)
	}
	finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
	if finished.Status != workflows.RunStatusSucceeded {
		t.Fatalf("run = %#v", finished)
	}

	for _, nodeID := range []string{"trigger", "action"} {
		detail, detailErr := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, nodeID)
		if detailErr != nil {
			t.Fatalf("GetWorkflowNodeRun(%s) error = %v", nodeID, detailErr)
		}
		if detail.NodeRun.InputArtifactRef == "" || len(detail.NodeRun.InputJSON) > workflows.MaxInlineWorkflowJSONBytes {
			t.Fatalf("node %s input = %#v", nodeID, detail.NodeRun)
		}
		if len(detail.Attempts) != 1 || detail.Attempts[0].InputArtifactRef != detail.NodeRun.InputArtifactRef || len(detail.Attempts[0].InputJSON) > workflows.MaxInlineWorkflowJSONBytes {
			t.Fatalf("node %s attempts = %#v", nodeID, detail.Attempts)
		}
		if _, statErr := os.Stat(detail.NodeRun.InputArtifactRef); statErr != nil {
			t.Fatalf("node %s input artifact stat error = %v", nodeID, statErr)
		}
	}
	action.mu.Lock()
	if len(action.calls) != 1 {
		action.mu.Unlock()
		t.Fatalf("action calls = %d", len(action.calls))
	}
	input, ok := action.calls[0].Input.(map[string]any)
	action.mu.Unlock()
	if !ok || input["payload"] != payload {
		t.Fatalf("action received input type=%T payload length=%d", input, len(fmt.Sprint(input["payload"])))
	}

	for _, query := range []string{
		`SELECT MAX(length(input_json)), MAX(length(output_json)) FROM workflow_run WHERE id = ?`,
		`SELECT MAX(length(input_json)), MAX(length(output_json)) FROM workflow_node_run WHERE run_id = ?`,
		`SELECT MAX(length(input_json)), MAX(length(output_json)) FROM workflow_node_attempt WHERE run_id = ?`,
	} {
		var inputBytes, outputBytes int
		if err := store.DB().QueryRowContext(ctx, query, started.Run.ID).Scan(&inputBytes, &outputBytes); err != nil {
			t.Fatalf("query SQLite inline sizes: %v", err)
		}
		if inputBytes > workflows.MaxInlineWorkflowJSONBytes || outputBytes > workflows.MaxInlineWorkflowJSONBytes {
			t.Fatalf("SQLite inline sizes input=%d output=%d", inputBytes, outputBytes)
		}
	}
}

func TestControllerPersistsLargeActionAndRunOutputs(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	payload := strings.Repeat("large-action-output-", workflows.MaxInlineWorkflowJSONBytes/len("large-action-output-")+128)
	actions := workflows.NewActionRegistry()
	action := &controllerActionProvider{output: map[string]any{"payload": payload}}
	if err := actions.Register("mock", action); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{Actions: actions}, actions)
	spec := workflows.WorkflowSpec{
		Name: "large action output",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "action", Type: workflows.NodeTypeAction, Config: json.RawMessage(`{"provider":"mock","action":"large"}`)},
		},
		Edges:    []workflows.EdgeSpec{{ID: "trigger-action", SourceNodeID: "trigger", TargetNodeID: "action"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
	workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
	started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
	if finished.Status != workflows.RunStatusSucceeded || finished.OutputArtifactRef == "" || len(finished.OutputJSON) > workflows.MaxInlineWorkflowJSONBytes {
		t.Fatalf("run = %#v", finished)
	}
	detail, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "action")
	if err != nil {
		t.Fatalf("GetWorkflowNodeRun(action) error = %v", err)
	}
	if detail.NodeRun.ArtifactRef == "" || len(detail.NodeRun.OutputJSON) > workflows.MaxInlineWorkflowJSONBytes || len(detail.Attempts) != 1 || detail.Attempts[0].ArtifactRef != detail.NodeRun.ArtifactRef {
		t.Fatalf("action detail = %#v", detail)
	}
	content, err := os.ReadFile(detail.NodeRun.ArtifactRef)
	if err != nil {
		t.Fatalf("ReadFile(action output) error = %v", err)
	}
	var output map[string]any
	if err := json.Unmarshal(content, &output); err != nil || output["payload"] != payload {
		t.Fatalf("action output payload length=%d error=%v", len(fmt.Sprint(output["payload"])), err)
	}
	runContent, err := os.ReadFile(finished.OutputArtifactRef)
	if err != nil {
		t.Fatalf("ReadFile(run output) error = %v", err)
	}
	var runOutput map[string]any
	if err := json.Unmarshal(runContent, &runOutput); err != nil {
		t.Fatalf("decode run output error = %v", err)
	}
	actionOutput, ok := runOutput["action"].(map[string]any)
	if !ok || actionOutput["payload"] != payload {
		t.Fatalf("run output action payload length=%d", len(fmt.Sprint(actionOutput["payload"])))
	}
	var runInputBytes, runOutputBytes int
	if err := store.DB().QueryRowContext(ctx, `SELECT length(input_json), length(output_json) FROM workflow_run WHERE id = ?`, started.Run.ID).Scan(&runInputBytes, &runOutputBytes); err != nil {
		t.Fatalf("query workflow run inline sizes: %v", err)
	}
	if runInputBytes > workflows.MaxInlineWorkflowJSONBytes || runOutputBytes > workflows.MaxInlineWorkflowJSONBytes {
		t.Fatalf("workflow run inline sizes input=%d output=%d", runInputBytes, runOutputBytes)
	}
}

func TestControllerPersistsLargeHTTPResponse(t *testing.T) {
	ctx := context.Background()
	payload := strings.Repeat("large-http-response-", workflows.MaxInlineWorkflowJSONBytes/len("large-http-response-")+128)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{"payload": payload})
	}))
	defer server.Close()
	store := newDefinitionServiceStore(t)
	harness := newControllerHarness(t, store, workflows.BuiltinExecutorDependencies{HTTPClient: server.Client()}, workflows.NewActionRegistry())
	spec := workflows.WorkflowSpec{
		Name: "large HTTP response",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "http", Type: workflows.NodeTypeHTTP, Config: json.RawMessage(fmt.Sprintf(`{"url":%q}`, server.URL))},
		},
		Edges:    []workflows.EdgeSpec{{ID: "trigger-http", SourceNodeID: "trigger", TargetNodeID: "http"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
	workflowID := createAndPublishControllerWorkflow(t, ctx, harness.definitions, spec)
	started, err := harness.controller.StartWorkflowRun(ctx, workflows.StartRunRequest{WorkflowID: workflowID, TriggerNodeID: "trigger"})
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	finished := driveControllerRun(t, ctx, harness.controller, started.Run.ID)
	if finished.Status != workflows.RunStatusSucceeded {
		t.Fatalf("run = %#v", finished)
	}
	detail, err := harness.controller.GetWorkflowNodeRun(ctx, started.Run.ID, "http")
	if err != nil {
		t.Fatalf("GetWorkflowNodeRun(http) error = %v", err)
	}
	if detail.NodeRun.ArtifactRef == "" || len(detail.NodeRun.OutputJSON) > workflows.MaxInlineWorkflowJSONBytes || len(detail.NodeRun.RawOutput) > workflows.MaxInlineWorkflowJSONBytes {
		t.Fatalf("HTTP node = %#v", detail.NodeRun)
	}
	if len(detail.Attempts) != 1 || !detail.Attempts[0].OutputTruncated || detail.Attempts[0].ArtifactRef != detail.NodeRun.ArtifactRef {
		t.Fatalf("HTTP attempts = %#v", detail.Attempts)
	}
	foundRaw := false
	for _, artifact := range detail.NodeRun.Artifacts {
		if artifact.Name == "raw-output.txt" {
			foundRaw = true
			content, readErr := os.ReadFile(artifact.Path)
			if readErr != nil || !strings.Contains(string(content), payload) {
				t.Fatalf("raw HTTP artifact length=%d error=%v", len(content), readErr)
			}
		}
	}
	if !foundRaw {
		t.Fatalf("HTTP artifacts missing raw response: %#v", detail.NodeRun.Artifacts)
	}
}

type controllerHarness struct {
	controller  *workflows.Controller
	definitions *workflows.DefinitionService
}

func newControllerHarness(t *testing.T, store *configstore.ConfigStore, dependencies workflows.BuiltinExecutorDependencies, actions *workflows.ActionRegistry) controllerHarness {
	t.Helper()
	catalog := workflows.NewBuiltinNodeCatalog()
	expressions, err := workflows.NewExpressionEnvironment()
	if err != nil {
		t.Fatalf("NewExpressionEnvironment() error = %v", err)
	}
	dependencies.Expressions = expressions
	if dependencies.Actions == nil {
		dependencies.Actions = actions
	}
	registry, err := workflows.NewBuiltinExecutorRegistry(dependencies)
	if err != nil {
		t.Fatalf("NewBuiltinExecutorRegistry() error = %v", err)
	}
	artifactStore, err := workflows.NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore() error = %v", err)
	}
	controller, err := workflows.NewController(store, registry, catalog, expressions, artifactStore, workflows.NewEventHub(), nil, workflows.ControllerConfig{
		WorkerCount: 2, PollInterval: time.Millisecond, LeaseDuration: 50 * time.Millisecond, RecoveryBatchSize: 20,
	})
	if err != nil {
		t.Fatalf("NewController() error = %v", err)
	}
	definitions, err := workflows.NewDefinitionService(store, catalog, actions)
	if err != nil {
		t.Fatalf("NewDefinitionService() error = %v", err)
	}
	return controllerHarness{controller: controller, definitions: definitions}
}

func createAndPublishControllerWorkflow(t *testing.T, ctx context.Context, service *workflows.DefinitionService, spec workflows.WorkflowSpec) string {
	t.Helper()
	detail, _, validation, err := service.CreateWorkflow(ctx, spec, "")
	if err != nil || !validation.Valid {
		t.Fatalf("CreateWorkflow() detail=%#v validation=%#v error=%v", detail, validation, err)
	}
	published, err := service.PublishWorkflow(ctx, detail.Workflow.ID, detail.Draft.SpecHash, nil)
	if err != nil || !published.Published {
		t.Fatalf("PublishWorkflow() result=%#v error=%v", published, err)
	}
	return detail.Workflow.ID
}

func createWorkflowAgent(t *testing.T, store *configstore.ConfigStore, id string) {
	t.Helper()
	if _, err := store.CreateAgentDefinition(context.Background(), domain.AgentDefinition{
		ID: id, Name: id, Enabled: true, Provider: "codex", ConfigJSON: `{}`,
	}); err != nil {
		t.Fatalf("CreateAgentDefinition(%s) error = %v", id, err)
	}
}

func driveControllerRun(t *testing.T, ctx context.Context, controller *workflows.Controller, runID string) workflows.WorkflowRun {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		detail, err := controller.GetWorkflowRun(ctx, runID, false)
		if err != nil {
			t.Fatalf("GetWorkflowRun() error = %v", err)
		}
		if detail.Run.Status.Terminal() {
			return detail.Run
		}
		worked, err := controller.ProcessOnce(ctx, "integration-worker")
		if err != nil {
			t.Fatalf("ProcessOnce() error = %v", err)
		}
		if !worked {
			time.Sleep(2 * time.Millisecond)
		}
	}
	t.Fatalf("workflow run %s did not finish", runID)
	return workflows.WorkflowRun{}
}

func controllerNodeStatuses(nodes []workflows.WorkflowNodeRun) map[string]workflows.NodeStatus {
	result := make(map[string]workflows.NodeStatus, len(nodes))
	for _, node := range nodes {
		result[node.NodeID] = node.Status
	}
	return result
}

func primaryControllerWorkflowSpec() workflows.WorkflowSpec {
	return workflows.WorkflowSpec{
		Name: "primary chain",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "command", Type: workflows.NodeTypeCommand, Config: json.RawMessage(`{"command":"collect"}`)},
			{ID: "analysis", Type: workflows.NodeTypeAgent, Config: json.RawMessage(`{"agent_definition_id":"analysis-agent"}`), InputBindings: map[string]string{"prompt": `"Analyze: " + nodes.command.stdout`}},
			{ID: "condition", Type: workflows.NodeTypeCondition, Config: json.RawMessage(`{"expression":"nodes.analysis.score >= 0.8"}`)},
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

type controllerAgentInvoker struct {
	mu    sync.Mutex
	score float64
	calls []string
}

func (i *controllerAgentInvoker) InvokeAgent(_ context.Context, request workflows.AgentInvocationRequest) (workflows.AgentInvocationResult, error) {
	i.mu.Lock()
	i.calls = append(i.calls, request.AgentDefinitionID)
	i.mu.Unlock()
	if request.AgentDefinitionID == "analysis-agent" {
		return workflows.AgentInvocationResult{Text: fmt.Sprintf(`{"score":%v}`, i.score), JSON: map[string]any{"score": i.score}}, nil
	}
	return workflows.AgentInvocationResult{Text: fmt.Sprintf(`{"notified":true,"text":%q}`, request.AgentDefinitionID), JSON: map[string]any{"notified": true, "text": request.AgentDefinitionID}}, nil
}

func (i *controllerAgentInvoker) callsFor(id string) int {
	i.mu.Lock()
	defer i.mu.Unlock()
	count := 0
	for _, call := range i.calls {
		if call == id {
			count++
		}
	}
	return count
}

type controllerCommandInvoker struct {
	mu    sync.Mutex
	calls int
	fail  bool
}

func (i *controllerCommandInvoker) InvokeCommand(_ context.Context, _ workflows.CommandInvocationRequest) (workflows.CommandInvocationResult, error) {
	i.mu.Lock()
	i.calls++
	fail := i.fail
	i.mu.Unlock()
	if fail {
		return workflows.CommandInvocationResult{Output: "failed", Stderr: "failed", ExitCode: 1}, errors.New("command failed")
	}
	return workflows.CommandInvocationResult{Stdout: "facts", Output: "facts", Success: true}, nil
}

type controllerLLMInvoker struct {
	mu       sync.Mutex
	calls    int
	failures int
	output   any
}

type blockingControllerLLMInvoker struct {
	once    sync.Once
	started chan struct{}
}

func (i *blockingControllerLLMInvoker) InvokeLLM(ctx context.Context, _ workflows.LLMInvocationRequest) (workflows.LLMInvocationResult, error) {
	i.once.Do(func() { close(i.started) })
	<-ctx.Done()
	return workflows.LLMInvocationResult{}, ctx.Err()
}

func (i *controllerLLMInvoker) InvokeLLM(_ context.Context, request workflows.LLMInvocationRequest) (workflows.LLMInvocationResult, error) {
	i.mu.Lock()
	i.calls++
	call := i.calls
	failures := i.failures
	output := i.output
	i.mu.Unlock()
	if call <= failures {
		return workflows.LLMInvocationResult{}, errors.New("transient LLM failure")
	}
	if output == nil {
		output = map[string]any{"text": request.Prompt}
	}
	text := request.Prompt
	if encoded, err := json.Marshal(output); err == nil {
		text = string(encoded)
	}
	return workflows.LLMInvocationResult{Text: text, JSON: output, Model: "fake"}, nil
}

func (i *controllerLLMInvoker) callCount() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.calls
}

type controllerActionProvider struct {
	mu     sync.Mutex
	calls  []workflows.ActionRequest
	output any
}

func (p *controllerActionProvider) ExecuteAction(_ context.Context, request workflows.ActionRequest) (any, error) {
	p.mu.Lock()
	p.calls = append(p.calls, request)
	output := p.output
	p.mu.Unlock()
	if output != nil {
		return output, nil
	}
	return map[string]any{"sent": true, "idempotency_key": request.IdempotencyKey}, nil
}

func (p *controllerActionProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

var _ workflows.AgentInvoker = (*controllerAgentInvoker)(nil)
var _ workflows.CommandInvoker = (*controllerCommandInvoker)(nil)
var _ workflows.LLMInvoker = (*controllerLLMInvoker)(nil)
var _ workflows.LLMInvoker = (*blockingControllerLLMInvoker)(nil)
var _ workflows.ActionProvider = (*controllerActionProvider)(nil)

func simpleLLMWorkflowSpec(name string, retry workflows.RetryPolicy) workflows.WorkflowSpec {
	return workflows.WorkflowSpec{
		Name: name,
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "llm", Type: workflows.NodeTypeLLM, Config: json.RawMessage(`{"prompt":"work"}`), Retry: retry},
		},
		Edges:    []workflows.EdgeSpec{{ID: "trigger-llm", SourceNodeID: "trigger", TargetNodeID: "llm"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
}
