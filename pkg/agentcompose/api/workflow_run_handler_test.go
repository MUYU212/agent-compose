package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"

	"agent-compose/pkg/workflows"
	agentcomposev2 "agent-compose/proto/agentcompose/v2"
	"agent-compose/proto/agentcompose/v2/agentcomposev2connect"
)

func TestWorkflowRunHandlerStartAndStop(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 14, 13, 0, 0, 0, time.UTC)
	backend := &fakeWorkflowRunBackend{}
	backend.start = func(_ context.Context, request workflows.StartRunRequest) (workflows.StartRunResult, error) {
		if request.WorkflowID != "wf-1" || request.Revision != 2 || request.TriggerNodeID != "manual" || request.ClientRequestID != "request-1" {
			t.Fatalf("StartWorkflowRun request = %#v", request)
		}
		input, ok := request.Input.(map[string]any)
		if !ok || input["incident"] != "INC-1" {
			t.Fatalf("StartWorkflowRun input = %#v", request.Input)
		}
		return workflows.StartRunResult{
			Run: workflows.WorkflowRun{
				ID: "run-1", WorkflowID: request.WorkflowID, WorkflowName: "triage", Revision: request.Revision,
				SpecHash: "hash", TriggerNodeID: request.TriggerNodeID, ClientRequestID: request.ClientRequestID,
				InputJSON: `{"incident":"INC-1"}`, Status: workflows.RunStatusQueued, CreatedAt: now, UpdatedAt: now,
			},
			Started: true, Warnings: []string{"side effect retries are disabled"},
		}, nil
	}
	backend.stop = func(_ context.Context, runID, reason string) (workflows.WorkflowRun, bool, error) {
		if runID != "run-1" || reason != "operator request" {
			t.Fatalf("RequestStop args = %q, %q", runID, reason)
		}
		return workflows.WorkflowRun{
			ID: runID, WorkflowID: "wf-1", Revision: 2, SpecHash: "hash", TriggerNodeID: "manual",
			InputJSON: `{}`, Status: workflows.RunStatusCanceling, CancelReason: reason, CreatedAt: now, UpdatedAt: now,
		}, true, nil
	}
	handler := NewWorkflowRunHandler(backend, &fakeWorkflowRunEventStore{})
	input, err := structpb.NewValue(map[string]any{"incident": "INC-1"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := handler.StartWorkflowRun(context.Background(), connect.NewRequest(&agentcomposev2.StartWorkflowRunRequest{
		WorkflowId: " wf-1 ", Revision: 2, TriggerNodeId: " manual ", Input: input, ClientRequestId: " request-1 ",
	}))
	if err != nil {
		t.Fatalf("StartWorkflowRun() error = %v", err)
	}
	if !started.Msg.GetStarted() || started.Msg.GetDeduplicated() || started.Msg.GetRun().GetStatus() != agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_QUEUED || len(started.Msg.GetWarnings()) != 1 {
		t.Fatalf("StartWorkflowRun() = %#v", started.Msg)
	}
	stopped, err := handler.StopWorkflowRun(context.Background(), connect.NewRequest(&agentcomposev2.StopWorkflowRunRequest{
		RunId: " run-1 ", Reason: " operator request ",
	}))
	if err != nil {
		t.Fatalf("StopWorkflowRun() error = %v", err)
	}
	if !stopped.Msg.GetStopRequested() || stopped.Msg.GetRun().GetStatus() != agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_CANCELING {
		t.Fatalf("StopWorkflowRun() = %#v", stopped.Msg)
	}
}

func TestWorkflowRunHandlerListAndNodeDetail(t *testing.T) {
	t.Parallel()

	started := time.Date(2026, 7, 14, 10, 0, 0, 0, time.UTC)
	backend := &fakeWorkflowRunBackend{}
	backend.list = func(_ context.Context, options workflows.WorkflowRunListOptions) (workflows.WorkflowRunListResult, error) {
		if options.WorkflowID != "wf-1" || options.Revision != 3 || options.Status != workflows.RunStatusSucceeded || options.TriggerID != "cron" || options.Offset != 5 || options.Limit != 10 {
			t.Fatalf("ListWorkflowRuns options = %#v", options)
		}
		if !options.StartedFrom.Equal(started) || !options.StartedTo.Equal(started.Add(time.Hour)) {
			t.Fatalf("ListWorkflowRuns time range = %v..%v", options.StartedFrom, options.StartedTo)
		}
		return workflows.WorkflowRunListResult{
			Runs: []workflows.WorkflowRun{{
				ID: "run-1", WorkflowID: "wf-1", Revision: 3, SpecHash: "hash", TriggerID: "cron", TriggerNodeID: "schedule",
				InputJSON: `{}`, OutputJSON: `{}`, Status: workflows.RunStatusSucceeded, CreatedAt: started, StartedAt: started, CompletedAt: started.Add(time.Minute), UpdatedAt: started.Add(time.Minute),
			}},
			TotalCount: 16, HasMore: true, NextOffset: 6,
		}, nil
	}
	backend.node = func(_ context.Context, runID, nodeID string) (workflows.WorkflowNodeRunDetail, error) {
		if runID != "run-1" || nodeID != "analyze" {
			t.Fatalf("GetWorkflowNodeRun args = %q, %q", runID, nodeID)
		}
		return workflows.WorkflowNodeRunDetail{
			NodeRun:  workflows.WorkflowNodeRun{RunID: runID, WorkflowID: "wf-1", Revision: 3, NodeID: nodeID, NodeType: workflows.NodeTypeAgent, Status: workflows.NodeStatusSucceeded, InputJSON: `{}`, OutputJSON: `{"ok":true}`},
			Attempts: []workflows.WorkflowNodeAttempt{{ID: "attempt-1", RunID: runID, NodeID: nodeID, Number: 1, Status: workflows.AttemptStatusSucceeded, InputJSON: `{}`, OutputJSON: `{"ok":true}`}},
		}, nil
	}
	handler := NewWorkflowRunHandler(backend, &fakeWorkflowRunEventStore{})
	listed, err := handler.ListWorkflowRuns(context.Background(), connect.NewRequest(&agentcomposev2.ListWorkflowRunsRequest{
		WorkflowId: "wf-1", WorkflowRevision: 3, Status: agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_SUCCEEDED,
		TriggerId: "cron", StartedFrom: started.Format(time.RFC3339), StartedTo: started.Add(time.Hour).Format(time.RFC3339), Offset: 5, Limit: 10,
	}))
	if err != nil {
		t.Fatalf("ListWorkflowRuns() error = %v", err)
	}
	if len(listed.Msg.GetRuns()) != 1 || listed.Msg.GetTotalCount() != 16 || !listed.Msg.GetHasMore() || listed.Msg.GetNextOffset() != 6 {
		t.Fatalf("ListWorkflowRuns() = %#v", listed.Msg)
	}
	node, err := handler.GetWorkflowNodeRun(context.Background(), connect.NewRequest(&agentcomposev2.GetWorkflowNodeRunRequest{RunId: "run-1", NodeId: "analyze"}))
	if err != nil {
		t.Fatalf("GetWorkflowNodeRun() error = %v", err)
	}
	if node.Msg.GetNodeRun().GetNodeType() != "agent" || len(node.Msg.GetAttempts()) != 1 || node.Msg.GetAttempts()[0].GetAttemptId() != "attempt-1" {
		t.Fatalf("GetWorkflowNodeRun() = %#v", node.Msg)
	}
}

func TestWorkflowRunHandlerFollowEventsReplaysAfterSequence(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 14, 14, 0, 0, 0, time.UTC)
	backend := &fakeWorkflowRunBackend{}
	backend.get = func(_ context.Context, runID string, includeNodes bool) (workflows.WorkflowRunDetail, error) {
		if runID != "run-1" || includeNodes {
			t.Fatalf("GetWorkflowRun args = %q, %v", runID, includeNodes)
		}
		return workflows.WorkflowRunDetail{Run: workflows.WorkflowRun{
			ID: runID, WorkflowID: "wf-1", Revision: 1, SpecHash: "hash", TriggerNodeID: "manual",
			InputJSON: `{}`, Status: workflows.RunStatusSucceeded, CreatedAt: now, UpdatedAt: now,
		}}, nil
	}
	eventStore := &fakeWorkflowRunEventStore{events: []workflows.WorkflowRunEvent{
		{ID: "event-1", RunID: "run-1", Sequence: 1, Type: workflows.RunEventRunQueued, RunStatus: workflows.RunStatusQueued, PayloadJSON: `{}`, CreatedAt: now},
		{ID: "event-2", RunID: "run-1", Sequence: 2, Type: workflows.RunEventNodeStarted, NodeID: "analyze", NodeStatus: workflows.NodeStatusRunning, PayloadJSON: `{"attempt":1}`, CreatedAt: now},
		{ID: "event-3", RunID: "run-1", Sequence: 3, Type: workflows.RunEventRunSucceeded, RunStatus: workflows.RunStatusSucceeded, PayloadJSON: `{}`, CreatedAt: now},
	}}
	client, closeServer := newWorkflowRunHandlerTestClient(t, NewWorkflowRunHandler(backend, eventStore))
	defer closeServer()
	stream, err := client.FollowWorkflowRunEvents(context.Background(), connect.NewRequest(&agentcomposev2.FollowWorkflowRunEventsRequest{RunId: "run-1", AfterSequence: 1}))
	if err != nil {
		t.Fatalf("FollowWorkflowRunEvents() setup error = %v", err)
	}
	var events []*agentcomposev2.WorkflowRunEvent
	for stream.Receive() {
		events = append(events, stream.Msg())
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("FollowWorkflowRunEvents() stream error = %v", err)
	}
	if len(events) != 2 || events[0].GetSequence() != 2 || events[1].GetSequence() != 3 {
		t.Fatalf("events = %#v", events)
	}
}

func TestWorkflowRunHandlerRejectsInvalidTransportValues(t *testing.T) {
	t.Parallel()

	handler := NewWorkflowRunHandler(&fakeWorkflowRunBackend{}, &fakeWorkflowRunEventStore{})
	if _, err := handler.StartWorkflowRun(context.Background(), connect.NewRequest(&agentcomposev2.StartWorkflowRunRequest{WorkflowId: "wf-1"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("missing trigger code = %s", connect.CodeOf(err))
	}
	if _, err := handler.ListWorkflowRuns(context.Background(), connect.NewRequest(&agentcomposev2.ListWorkflowRunsRequest{StartedFrom: "yesterday"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("invalid started_from code = %s", connect.CodeOf(err))
	}
}

func newWorkflowRunHandlerTestClient(t *testing.T, handler *WorkflowRunHandler) (agentcomposev2connect.WorkflowRunServiceClient, func()) {
	t.Helper()
	mux := http.NewServeMux()
	path, serviceHandler := agentcomposev2connect.NewWorkflowRunServiceHandler(handler)
	mux.Handle(path, serviceHandler)
	server := httptest.NewServer(mux)
	return agentcomposev2connect.NewWorkflowRunServiceClient(server.Client(), server.URL), server.Close
}

type fakeWorkflowRunBackend struct {
	start func(context.Context, workflows.StartRunRequest) (workflows.StartRunResult, error)
	get   func(context.Context, string, bool) (workflows.WorkflowRunDetail, error)
	list  func(context.Context, workflows.WorkflowRunListOptions) (workflows.WorkflowRunListResult, error)
	node  func(context.Context, string, string) (workflows.WorkflowNodeRunDetail, error)
	stop  func(context.Context, string, string) (workflows.WorkflowRun, bool, error)
}

func (f *fakeWorkflowRunBackend) StartWorkflowRun(ctx context.Context, request workflows.StartRunRequest) (workflows.StartRunResult, error) {
	if f.start == nil {
		return workflows.StartRunResult{}, errors.New("unexpected StartWorkflowRun call")
	}
	return f.start(ctx, request)
}

func (f *fakeWorkflowRunBackend) GetWorkflowRun(ctx context.Context, runID string, includeNodes bool) (workflows.WorkflowRunDetail, error) {
	if f.get == nil {
		return workflows.WorkflowRunDetail{}, errors.New("unexpected GetWorkflowRun call")
	}
	return f.get(ctx, runID, includeNodes)
}

func (f *fakeWorkflowRunBackend) ListWorkflowRuns(ctx context.Context, options workflows.WorkflowRunListOptions) (workflows.WorkflowRunListResult, error) {
	if f.list == nil {
		return workflows.WorkflowRunListResult{}, errors.New("unexpected ListWorkflowRuns call")
	}
	return f.list(ctx, options)
}

func (f *fakeWorkflowRunBackend) GetWorkflowNodeRun(ctx context.Context, runID, nodeID string) (workflows.WorkflowNodeRunDetail, error) {
	if f.node == nil {
		return workflows.WorkflowNodeRunDetail{}, errors.New("unexpected GetWorkflowNodeRun call")
	}
	return f.node(ctx, runID, nodeID)
}

func (f *fakeWorkflowRunBackend) RequestStop(ctx context.Context, runID, reason string) (workflows.WorkflowRun, bool, error) {
	if f.stop == nil {
		return workflows.WorkflowRun{}, false, errors.New("unexpected RequestStop call")
	}
	return f.stop(ctx, runID, reason)
}

type fakeWorkflowRunEventStore struct {
	events []workflows.WorkflowRunEvent
	err    error
}

func (f *fakeWorkflowRunEventStore) ListWorkflowRunEvents(_ context.Context, runID string, after int64, limit int) ([]workflows.WorkflowRunEvent, error) {
	if f.err != nil {
		return nil, f.err
	}
	items := make([]workflows.WorkflowRunEvent, 0)
	for _, event := range f.events {
		if event.RunID == runID && event.Sequence > after {
			items = append(items, event)
			if len(items) == limit {
				break
			}
		}
	}
	return items, nil
}
