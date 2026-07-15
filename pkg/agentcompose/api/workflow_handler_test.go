package api

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workflows"
	agentcomposev2 "agent-compose/proto/agentcompose/v2"
)

func TestWorkflowSpecProtoRoundTrip(t *testing.T) {
	t.Parallel()

	config, err := structpb.NewStruct(map[string]any{
		"agent_definition_id": "agent-1",
		"output_schema": map[string]any{
			"type":     "object",
			"required": []any{"summary"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	input := &agentcomposev2.WorkflowSpec{
		Name:        "triage",
		Description: "analyze and notify",
		Settings: &agentcomposev2.WorkflowRunSettings{
			ConcurrencyPolicy:    agentcomposev2.WorkflowRunConcurrencyPolicy_WORKFLOW_RUN_CONCURRENCY_POLICY_PARALLEL,
			MaxParallelNodes:     4,
			MaxEventChainDepth:   12,
			DefaultNodeTimeoutMs: 9_000,
		},
		Labels: map[string]string{"team": "security"},
		Nodes: []*agentcomposev2.WorkflowNode{
			{
				NodeId:          "analyze",
				Name:            "Analyze",
				Type:            "agent",
				Version:         "v1",
				Config:          config,
				InputBindings:   map[string]string{"payload": "trigger.input"},
				InputExpression: "trigger.input",
				TimeoutMs:       3_000,
				Retry: &agentcomposev2.WorkflowRetryPolicy{
					MaxAttempts:      2,
					InitialBackoffMs: 100,
					MaxBackoffMs:     500,
					Multiplier:       2,
				},
				FailurePolicy: agentcomposev2.WorkflowNodeFailurePolicy_WORKFLOW_NODE_FAILURE_POLICY_CONTINUE,
				SandboxGroup:  "analysis",
				Position:      &agentcomposev2.WorkflowNodePosition{X: 12.5, Y: 30},
			},
		},
		Triggers: []*agentcomposev2.WorkflowTriggerSpec{
			{TriggerId: "manual", NodeId: "analyze", Kind: agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_MANUAL, Enabled: true, Config: &structpb.Struct{}},
		},
	}

	domainSpec, err := WorkflowSpecFromProto(input)
	if err != nil {
		t.Fatalf("WorkflowSpecFromProto() error = %v", err)
	}
	if domainSpec.Settings.ConcurrencyPolicy != workflows.WorkflowConcurrencyParallel {
		t.Fatalf("concurrency = %q", domainSpec.Settings.ConcurrencyPolicy)
	}
	var configMap map[string]any
	if err := json.Unmarshal(domainSpec.Nodes[0].Config, &configMap); err != nil {
		t.Fatal(err)
	}
	if configMap["agent_definition_id"] != "agent-1" {
		t.Fatalf("config = %#v", configMap)
	}

	output, err := WorkflowSpecToProto(domainSpec)
	if err != nil {
		t.Fatalf("WorkflowSpecToProto() error = %v", err)
	}
	if !proto.Equal(output, input) {
		t.Fatalf("round trip mismatch\n got: %#v\nwant: %#v", output, input)
	}
}

func TestWorkflowHandlerCreateAndPublish(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 14, 12, 0, 0, 0, time.UTC)
	spec := workflowHandlerTestSpec()
	specJSON, err := workflows.EncodeWorkflowSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := workflows.WorkflowSpecHash(spec)
	if err != nil {
		t.Fatal(err)
	}
	backend := &fakeWorkflowBackend{}
	backend.createWorkflow = func(_ context.Context, got workflows.WorkflowSpec, requestID string) (workflows.WorkflowDetail, bool, workflows.ValidationResult, error) {
		if requestID != "request-1" || got.Name != spec.Name {
			t.Fatalf("CreateWorkflow args = %#v, %q", got, requestID)
		}
		item := workflows.Workflow{ID: "wf-1", Name: got.Name, DraftVersion: 1, CreatedAt: now, UpdatedAt: now}
		draft := workflows.WorkflowDraft{WorkflowID: item.ID, Version: 1, SpecHash: hash, SpecJSON: specJSON, CreatedAt: now, UpdatedAt: now}
		return workflows.WorkflowDetail{Workflow: item, Draft: &draft}, true, workflows.ValidationResult{Valid: true}, nil
	}
	backend.publishWorkflow = func(_ context.Context, workflowID, expectedHash string, enabled *bool) (workflows.PublishWorkflowResult, error) {
		if workflowID != "wf-1" || expectedHash != hash || enabled == nil || !*enabled {
			t.Fatalf("PublishWorkflow args = %q, %q, %#v", workflowID, expectedHash, enabled)
		}
		item := workflows.Workflow{ID: workflowID, Name: spec.Name, Enabled: true, CurrentRevision: 1, SpecHash: hash, CreatedAt: now, UpdatedAt: now}
		revision := workflows.WorkflowRevision{WorkflowID: workflowID, Revision: 1, SpecHash: hash, SpecJSON: specJSON, CreatedAt: now}
		return workflows.PublishWorkflowResult{
			Workflow: item, Revision: revision,
			Validation: workflows.ValidationResult{Valid: true, SpecHash: hash, NormalizedSpec: spec},
			Published:  true,
		}, nil
	}
	handler := NewWorkflowHandler(backend)
	protoSpec, err := WorkflowSpecToProto(spec)
	if err != nil {
		t.Fatal(err)
	}

	created, err := handler.CreateWorkflow(context.Background(), connect.NewRequest(&agentcomposev2.CreateWorkflowRequest{
		Spec: protoSpec, ClientRequestId: " request-1 ",
	}))
	if err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}
	if !created.Msg.GetCreated() || created.Msg.GetWorkflow().GetDraft().GetSpecHash() != hash {
		t.Fatalf("CreateWorkflow() = %#v", created.Msg)
	}
	enabled := true
	published, err := handler.PublishWorkflow(context.Background(), connect.NewRequest(&agentcomposev2.PublishWorkflowRequest{
		WorkflowId: "wf-1", ExpectedSpecHash: hash, Enabled: &enabled,
	}))
	if err != nil {
		t.Fatalf("PublishWorkflow() error = %v", err)
	}
	if !published.Msg.GetPublished() || published.Msg.GetUnchanged() || published.Msg.GetRevision().GetRevision() != 1 {
		t.Fatalf("PublishWorkflow() = %#v", published.Msg)
	}
}

func TestWorkflowHandlerMapsErrorsAndFiltersCatalog(t *testing.T) {
	t.Parallel()

	backend := &fakeWorkflowBackend{}
	backend.getWorkflow = func(context.Context, string, bool, bool) (workflows.WorkflowDetail, error) {
		return workflows.WorkflowDetail{}, domain.ResourceError(domain.ErrNotFound, "workflow", "missing", "workflow not found", nil)
	}
	handler := NewWorkflowHandler(backend)

	if _, err := handler.GetWorkflow(context.Background(), connect.NewRequest(&agentcomposev2.GetWorkflowRequest{})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("blank GetWorkflow code = %s, want invalid_argument", connect.CodeOf(err))
	}
	if _, err := handler.GetWorkflow(context.Background(), connect.NewRequest(&agentcomposev2.GetWorkflowRequest{WorkflowId: "missing"})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("missing GetWorkflow code = %s, want not_found", connect.CodeOf(err))
	}

	response, err := handler.ListWorkflowNodeTypes(context.Background(), connect.NewRequest(&agentcomposev2.ListWorkflowNodeTypesRequest{
		Category: "integration", ExcludeTriggers: true, Query: "action",
	}))
	if err != nil {
		t.Fatalf("ListWorkflowNodeTypes() error = %v", err)
	}
	if len(response.Msg.GetNodeTypes()) != 1 || response.Msg.GetNodeTypes()[0].GetType() != "action" {
		t.Fatalf("node types = %#v", response.Msg.GetNodeTypes())
	}
}

func TestWorkflowHandlerListsWorkflowRevisionsBeyondFirstStorePage(t *testing.T) {
	t.Parallel()

	revisions := make([]workflows.WorkflowRevision, 225)
	for index := range revisions {
		revisions[index] = workflows.WorkflowRevision{
			WorkflowID: "wf-deep", Revision: int64(225 - index), SpecHash: "hash",
		}
	}
	backend := &fakeWorkflowBackend{}
	backend.listWorkflowRevisions = func(_ context.Context, workflowID string, limit, offset int) ([]workflows.WorkflowRevision, error) {
		if workflowID != "wf-deep" || limit != maxWorkflowPageLimit {
			t.Fatalf("ListWorkflowRevisions args = %q, %d, %d", workflowID, limit, offset)
		}
		if offset >= len(revisions) {
			return nil, nil
		}
		end := offset + limit
		if end > len(revisions) {
			end = len(revisions)
		}
		return append([]workflows.WorkflowRevision(nil), revisions[offset:end]...), nil
	}
	response, err := NewWorkflowHandler(backend).ListWorkflowRevisions(context.Background(), connect.NewRequest(&agentcomposev2.ListWorkflowRevisionsRequest{
		WorkflowId: "wf-deep", Offset: 210, Limit: 10,
	}))
	if err != nil {
		t.Fatalf("ListWorkflowRevisions() error = %v", err)
	}
	if response.Msg.GetTotalCount() != 225 || !response.Msg.GetHasMore() || response.Msg.GetNextOffset() != 220 {
		t.Fatalf("pagination = total:%d has_more:%v next:%d", response.Msg.GetTotalCount(), response.Msg.GetHasMore(), response.Msg.GetNextOffset())
	}
	items := response.Msg.GetRevisions()
	if len(items) != 10 || items[0].GetRevision() != 15 || items[9].GetRevision() != 6 {
		t.Fatalf("revision page = %#v", items)
	}
}

func TestWorkflowHandlerUpdateDraftReturnsValidationIssues(t *testing.T) {
	t.Parallel()

	spec := workflowHandlerTestSpec()
	specJSON, err := workflows.EncodeWorkflowSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	backend := &fakeWorkflowBackend{}
	backend.updateWorkflowDraft = func(_ context.Context, workflowID string, got workflows.WorkflowSpec, expected string) (workflows.WorkflowDraft, workflows.ValidationResult, bool, error) {
		if workflowID != "wf-1" || got.Name != spec.Name || expected != "previous" {
			t.Fatalf("UpdateWorkflowDraft args = %q, %#v, %q", workflowID, got, expected)
		}
		return workflows.WorkflowDraft{WorkflowID: workflowID, Version: 2, SpecHash: "next", SpecJSON: specJSON}, workflows.ValidationResult{
			Valid:  false,
			Issues: []workflows.ValidationIssue{{Severity: workflows.ValidationSeverityError, Code: "unreachable", Path: "nodes[1]", Message: "node is unreachable", NodeID: "notify"}},
		}, false, nil
	}
	handler := NewWorkflowHandler(backend)
	protoSpec, err := WorkflowSpecToProto(spec)
	if err != nil {
		t.Fatal(err)
	}
	response, err := handler.UpdateWorkflowDraft(context.Background(), connect.NewRequest(&agentcomposev2.UpdateWorkflowDraftRequest{
		WorkflowId: "wf-1", Spec: protoSpec, ExpectedSpecHash: " previous ",
	}))
	if err != nil {
		t.Fatalf("UpdateWorkflowDraft() error = %v", err)
	}
	if len(response.Msg.GetIssues()) != 1 || response.Msg.GetIssues()[0].GetSeverity() != agentcomposev2.WorkflowValidationSeverity_WORKFLOW_VALIDATION_SEVERITY_ERROR {
		t.Fatalf("issues = %#v", response.Msg.GetIssues())
	}
}

func TestWorkflowHandlerPublishValidationFailureReturnsIssues(t *testing.T) {
	t.Parallel()

	issue := workflows.ValidationIssue{Severity: workflows.ValidationSeverityError, Code: "cycle", Path: "edges", Message: "workflow contains a cycle"}
	backend := &fakeWorkflowBackend{}
	backend.publishWorkflow = func(context.Context, string, string, *bool) (workflows.PublishWorkflowResult, error) {
		return workflows.PublishWorkflowResult{Validation: workflows.ValidationResult{Valid: false, Issues: []workflows.ValidationIssue{issue}}}, &workflows.ValidationError{Issues: []workflows.ValidationIssue{issue}}
	}
	handler := NewWorkflowHandler(backend)
	response, err := handler.PublishWorkflow(context.Background(), connect.NewRequest(&agentcomposev2.PublishWorkflowRequest{WorkflowId: "wf-1"}))
	if err != nil {
		t.Fatalf("PublishWorkflow() error = %v", err)
	}
	if response.Msg.GetPublished() || len(response.Msg.GetIssues()) != 1 || response.Msg.GetIssues()[0].GetCode() != "cycle" {
		t.Fatalf("PublishWorkflow() = %#v", response.Msg)
	}
}

func TestWorkflowHandlerListIncludesSoftDeletedWithoutDetailLookup(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 14, 12, 0, 0, 0, time.UTC)
	backend := &fakeWorkflowBackend{}
	backend.listWorkflows = func(_ context.Context, includeDeleted bool, limit, offset int) ([]workflows.Workflow, error) {
		if !includeDeleted || limit != maxWorkflowPageLimit || offset != 0 {
			t.Fatalf("ListWorkflows args = %v, %d, %d", includeDeleted, limit, offset)
		}
		return []workflows.Workflow{
			{ID: "active", Name: "Active", Enabled: true, CreatedAt: now, UpdatedAt: now},
			{ID: "removed", Name: "Removed", RemovedAt: now, CreatedAt: now, UpdatedAt: now},
		}, nil
	}
	backend.getWorkflow = func(_ context.Context, workflowID string, includeDraft, includeRevision bool) (workflows.WorkflowDetail, error) {
		if workflowID != "active" || !includeDraft || !includeRevision {
			t.Fatalf("GetWorkflow args = %q, %v, %v", workflowID, includeDraft, includeRevision)
		}
		return workflows.WorkflowDetail{Workflow: workflows.Workflow{ID: workflowID, Name: "Active", Enabled: true, CreatedAt: now, UpdatedAt: now}}, nil
	}
	handler := NewWorkflowHandler(backend)
	response, err := handler.ListWorkflows(context.Background(), connect.NewRequest(&agentcomposev2.ListWorkflowsRequest{IncludeDeleted: true}))
	if err != nil {
		t.Fatalf("ListWorkflows() error = %v", err)
	}
	if len(response.Msg.GetWorkflows()) != 2 || response.Msg.GetTotalCount() != 2 || response.Msg.GetWorkflows()[1].GetDeletedAt() == "" {
		t.Fatalf("ListWorkflows() = %#v", response.Msg)
	}
}

func TestWorkflowRunMappersPreserveValuesAndExecutionMetadata(t *testing.T) {
	t.Parallel()

	started := time.Date(2026, 7, 14, 12, 0, 0, 0, time.UTC)
	completed := started.Add(1500 * time.Millisecond)
	run, err := WorkflowRunToProto(workflows.WorkflowRun{
		ID: "run-1", WorkflowID: "wf-1", WorkflowName: "triage", Revision: 3,
		SpecHash: "hash", TriggerID: "manual", TriggerNodeID: "start",
		InputJSON: `{"incident":{"severity":8}}`, OutputJSON: `{"notified":true}`,
		Status: workflows.RunStatusSucceeded, TotalNodeCount: 4, CompletedNodeCount: 4,
		CreatedAt: started, StartedAt: started, CompletedAt: completed, UpdatedAt: completed,
	})
	if err != nil {
		t.Fatalf("WorkflowRunToProto() error = %v", err)
	}
	if run.GetDurationMs() != 1500 || run.GetStatus() != agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_SUCCEEDED {
		t.Fatalf("run = %#v", run)
	}
	if got := run.GetInput().GetStructValue().GetFields()["incident"].GetStructValue().GetFields()["severity"].GetNumberValue(); got != 8 {
		t.Fatalf("input severity = %v", got)
	}

	node, err := WorkflowNodeRunToProto(workflows.WorkflowNodeRun{
		RunID: "run-1", WorkflowID: "wf-1", Revision: 3, NodeID: "analyze", NodeType: workflows.NodeTypeAgent,
		Status: workflows.NodeStatusSucceeded, InputJSON: `{}`, OutputJSON: `{"summary":"ok"}`,
		AttemptCount: 2, MaxAttempts: 3, StartedAt: started, CompletedAt: completed,
		Artifacts: []workflows.WorkflowArtifact{{ID: "artifact-1", Name: "transcript", Path: "transcript.json", SizeBytes: 42}},
	})
	if err != nil {
		t.Fatalf("WorkflowNodeRunToProto() error = %v", err)
	}
	if node.GetCurrentAttempt() != 2 || len(node.GetArtifacts()) != 1 || node.GetArtifacts()[0].GetSizeBytes() != 42 {
		t.Fatalf("node = %#v", node)
	}

	event, err := WorkflowRunEventToProto(workflows.WorkflowRunEvent{
		ID: "event-1", RunID: "run-1", Sequence: 9, Type: workflows.RunEventNodeOutput,
		NodeID: "analyze", NodeStatus: workflows.NodeStatusSucceeded, PayloadJSON: `{"delta":"done"}`, CreatedAt: completed,
	})
	if err != nil {
		t.Fatalf("WorkflowRunEventToProto() error = %v", err)
	}
	if event.GetSequence() != 9 || event.GetType() != agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_OUTPUT {
		t.Fatalf("event = %#v", event)
	}
}

func workflowHandlerTestSpec() workflows.WorkflowSpec {
	return workflows.NormalizeWorkflowSpec(workflows.WorkflowSpec{
		Name: "triage",
		Nodes: []workflows.NodeSpec{{
			ID: "manual", Type: workflows.NodeTypeManual, Config: json.RawMessage(`{}`),
		}, {
			ID: "analyze", Type: workflows.NodeTypeAgent, Config: json.RawMessage(`{"agent_definition_id":"agent-1"}`),
		}},
		Edges:    []workflows.EdgeSpec{{ID: "manual-analyze", SourceNodeID: "manual", TargetNodeID: "analyze"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "manual", Kind: workflows.TriggerKindManual, Enabled: true, Config: json.RawMessage(`{}`)}},
	})
}

type fakeWorkflowBackend struct {
	createWorkflow           func(context.Context, workflows.WorkflowSpec, string) (workflows.WorkflowDetail, bool, workflows.ValidationResult, error)
	getWorkflow              func(context.Context, string, bool, bool) (workflows.WorkflowDetail, error)
	listWorkflows            func(context.Context, bool, int, int) ([]workflows.Workflow, error)
	updateWorkflowDraft      func(context.Context, string, workflows.WorkflowSpec, string) (workflows.WorkflowDraft, workflows.ValidationResult, bool, error)
	validateWorkflowDraft    func(context.Context, string, *workflows.WorkflowSpec) (workflows.ValidationResult, error)
	publishWorkflow          func(context.Context, string, string, *bool) (workflows.PublishWorkflowResult, error)
	getWorkflowRevision      func(context.Context, string, int64) (workflows.WorkflowRevision, error)
	listWorkflowRevisions    func(context.Context, string, int, int) ([]workflows.WorkflowRevision, error)
	deleteWorkflow           func(context.Context, string) (workflows.Workflow, bool, error)
	setWorkflowEnabled       func(context.Context, string, bool) (workflows.Workflow, error)
	setWorkflowTriggerEnable func(context.Context, string, string, bool) (workflows.WorkflowTrigger, error)
	listWorkflowNodeTypes    func() []workflows.NodeDefinition
}

func (f *fakeWorkflowBackend) CreateWorkflow(ctx context.Context, spec workflows.WorkflowSpec, requestID string) (workflows.WorkflowDetail, bool, workflows.ValidationResult, error) {
	if f.createWorkflow == nil {
		return workflows.WorkflowDetail{}, false, workflows.ValidationResult{}, errors.New("unexpected CreateWorkflow call")
	}
	return f.createWorkflow(ctx, spec, requestID)
}

func (f *fakeWorkflowBackend) GetWorkflow(ctx context.Context, workflowID string, includeDraft, includeRevision bool) (workflows.WorkflowDetail, error) {
	if f.getWorkflow == nil {
		return workflows.WorkflowDetail{}, errors.New("unexpected GetWorkflow call")
	}
	return f.getWorkflow(ctx, workflowID, includeDraft, includeRevision)
}

func (f *fakeWorkflowBackend) ListWorkflows(ctx context.Context, includeDeleted bool, limit, offset int) ([]workflows.Workflow, error) {
	if f.listWorkflows == nil {
		return nil, errors.New("unexpected ListWorkflows call")
	}
	return f.listWorkflows(ctx, includeDeleted, limit, offset)
}

func (f *fakeWorkflowBackend) UpdateWorkflowDraft(ctx context.Context, workflowID string, spec workflows.WorkflowSpec, expected string) (workflows.WorkflowDraft, workflows.ValidationResult, bool, error) {
	if f.updateWorkflowDraft == nil {
		return workflows.WorkflowDraft{}, workflows.ValidationResult{}, false, errors.New("unexpected UpdateWorkflowDraft call")
	}
	return f.updateWorkflowDraft(ctx, workflowID, spec, expected)
}

func (f *fakeWorkflowBackend) ValidateWorkflowDraft(ctx context.Context, workflowID string, spec *workflows.WorkflowSpec) (workflows.ValidationResult, error) {
	if f.validateWorkflowDraft == nil {
		return workflows.ValidationResult{}, errors.New("unexpected ValidateWorkflowDraft call")
	}
	return f.validateWorkflowDraft(ctx, workflowID, spec)
}

func (f *fakeWorkflowBackend) PublishWorkflow(ctx context.Context, workflowID, expected string, enabled *bool) (workflows.PublishWorkflowResult, error) {
	if f.publishWorkflow == nil {
		return workflows.PublishWorkflowResult{}, errors.New("unexpected PublishWorkflow call")
	}
	return f.publishWorkflow(ctx, workflowID, expected, enabled)
}

func (f *fakeWorkflowBackend) GetWorkflowRevision(ctx context.Context, workflowID string, revision int64) (workflows.WorkflowRevision, error) {
	if f.getWorkflowRevision == nil {
		return workflows.WorkflowRevision{}, errors.New("unexpected GetWorkflowRevision call")
	}
	return f.getWorkflowRevision(ctx, workflowID, revision)
}

func (f *fakeWorkflowBackend) ListWorkflowRevisions(ctx context.Context, workflowID string, limit, offset int) ([]workflows.WorkflowRevision, error) {
	if f.listWorkflowRevisions == nil {
		return nil, errors.New("unexpected ListWorkflowRevisions call")
	}
	return f.listWorkflowRevisions(ctx, workflowID, limit, offset)
}

func (f *fakeWorkflowBackend) DeleteWorkflow(ctx context.Context, workflowID string) (workflows.Workflow, bool, error) {
	if f.deleteWorkflow == nil {
		return workflows.Workflow{}, false, errors.New("unexpected DeleteWorkflow call")
	}
	return f.deleteWorkflow(ctx, workflowID)
}

func (f *fakeWorkflowBackend) SetWorkflowEnabled(ctx context.Context, workflowID string, enabled bool) (workflows.Workflow, error) {
	if f.setWorkflowEnabled == nil {
		return workflows.Workflow{}, errors.New("unexpected SetWorkflowEnabled call")
	}
	return f.setWorkflowEnabled(ctx, workflowID, enabled)
}

func (f *fakeWorkflowBackend) SetWorkflowTriggerEnabled(ctx context.Context, workflowID, triggerID string, enabled bool) (workflows.WorkflowTrigger, error) {
	if f.setWorkflowTriggerEnable == nil {
		return workflows.WorkflowTrigger{}, errors.New("unexpected SetWorkflowTriggerEnabled call")
	}
	return f.setWorkflowTriggerEnable(ctx, workflowID, triggerID, enabled)
}

func (f *fakeWorkflowBackend) ListWorkflowNodeTypes() []workflows.NodeDefinition {
	if f.listWorkflowNodeTypes != nil {
		return f.listWorkflowNodeTypes()
	}
	return workflows.NewBuiltinNodeCatalog().List()
}
