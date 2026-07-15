package api

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"connectrpc.com/connect"

	"agent-compose/pkg/workflows"
	agentcomposev2 "agent-compose/proto/agentcompose/v2"
	"agent-compose/proto/agentcompose/v2/agentcomposev2connect"
)

const (
	workflowRunEventBatchSize = 200
	workflowRunPollInterval   = 250 * time.Millisecond
)

// WorkflowRunBackend is the durable run-controller boundary used by Connect.
// It intentionally speaks only in workflow domain types, so the controller is
// independent of protobuf and transport concerns.
type WorkflowRunBackend interface {
	StartWorkflowRun(context.Context, workflows.StartRunRequest) (workflows.StartRunResult, error)
	GetWorkflowRun(context.Context, string, bool) (workflows.WorkflowRunDetail, error)
	ListWorkflowRuns(context.Context, workflows.WorkflowRunListOptions) (workflows.WorkflowRunListResult, error)
	GetWorkflowNodeRun(context.Context, string, string) (workflows.WorkflowNodeRunDetail, error)
	RequestStop(context.Context, string, string) (workflows.WorkflowRun, bool, error)
}

// WorkflowRunEventStore is separate from WorkflowRunBackend because events are
// replayed from durable storage even when the in-memory controller is absent or
// has restarted. configstore.ConfigStore satisfies this interface directly.
type WorkflowRunEventStore interface {
	ListWorkflowRunEvents(context.Context, string, int64, int) ([]workflows.WorkflowRunEvent, error)
}

type WorkflowRunHandler struct {
	backend    WorkflowRunBackend
	eventStore WorkflowRunEventStore
	eventHub   *workflows.EventHub
}

var _ agentcomposev2connect.WorkflowRunServiceHandler = (*WorkflowRunHandler)(nil)

func NewWorkflowRunHandler(backend WorkflowRunBackend, eventStore WorkflowRunEventStore, hubs ...*workflows.EventHub) *WorkflowRunHandler {
	handler := &WorkflowRunHandler{backend: backend, eventStore: eventStore}
	if len(hubs) > 0 {
		handler.eventHub = hubs[0]
	}
	return handler
}

func (h *WorkflowRunHandler) StartWorkflowRun(ctx context.Context, req *connect.Request[agentcomposev2.StartWorkflowRunRequest]) (*connect.Response[agentcomposev2.StartWorkflowRunResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	revision, err := optionalWorkflowRevision(req.Msg.GetRevision())
	if err != nil {
		return nil, err
	}
	triggerNodeID := strings.TrimSpace(req.Msg.GetTriggerNodeId())
	if triggerNodeID == "" {
		return nil, workflowInvalidArgument("trigger node id is required")
	}
	input := any(map[string]any{})
	if req.Msg.GetInput() != nil {
		input = req.Msg.GetInput().AsInterface()
	}
	result, err := h.backend.StartWorkflowRun(ctx, workflows.StartRunRequest{
		WorkflowID:      workflowID,
		Revision:        revision,
		TriggerNodeID:   triggerNodeID,
		Input:           input,
		ClientRequestID: strings.TrimSpace(req.Msg.GetClientRequestId()),
		CorrelationID:   strings.TrimSpace(req.Msg.GetCorrelationId()),
		ParentEventID:   strings.TrimSpace(req.Msg.GetParentEventId()),
		ParentRunID:     strings.TrimSpace(req.Msg.GetParentRunId()),
		EventChainDepth: int(req.Msg.GetEventChainDepth()),
	})
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoRun, err := WorkflowRunToProto(result.Run)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.StartWorkflowRunResponse{
		Run:          protoRun,
		Started:      result.Started,
		Deduplicated: result.Deduplicated,
		Warnings:     append([]string(nil), result.Warnings...),
	}), nil
}

func (h *WorkflowRunHandler) GetWorkflowRun(ctx context.Context, req *connect.Request[agentcomposev2.GetWorkflowRunRequest]) (*connect.Response[agentcomposev2.GetWorkflowRunResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	runID, err := requiredWorkflowRunID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	detail, err := h.backend.GetWorkflowRun(ctx, runID, req.Msg.GetIncludeNodeRuns())
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoDetail, err := WorkflowRunDetailToProto(detail)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.GetWorkflowRunResponse{Run: protoDetail}), nil
}

func (h *WorkflowRunHandler) ListWorkflowRuns(ctx context.Context, req *connect.Request[agentcomposev2.ListWorkflowRunsRequest]) (*connect.Response[agentcomposev2.ListWorkflowRunsResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	if req == nil || req.Msg == nil {
		return nil, workflowInvalidArgument("request is required")
	}
	revision, err := optionalWorkflowRevision(req.Msg.GetWorkflowRevision())
	if err != nil {
		return nil, err
	}
	status, err := WorkflowRunStatusFromProto(req.Msg.GetStatus())
	if err != nil {
		return nil, workflowInvalidArgumentError(err)
	}
	startedFrom, err := workflowOptionalTime("started_from", req.Msg.GetStartedFrom())
	if err != nil {
		return nil, err
	}
	startedTo, err := workflowOptionalTime("started_to", req.Msg.GetStartedTo())
	if err != nil {
		return nil, err
	}
	if !startedFrom.IsZero() && !startedTo.IsZero() && startedTo.Before(startedFrom) {
		return nil, workflowInvalidArgument("started_to must not be before started_from")
	}
	offset, limit := workflowPage(req.Msg.GetOffset(), req.Msg.GetLimit())
	result, err := h.backend.ListWorkflowRuns(ctx, workflows.WorkflowRunListOptions{
		WorkflowID:  strings.TrimSpace(req.Msg.GetWorkflowId()),
		Revision:    revision,
		Status:      status,
		TriggerID:   strings.TrimSpace(req.Msg.GetTriggerId()),
		StartedFrom: startedFrom,
		StartedTo:   startedTo,
		Offset:      offset,
		Limit:       limit,
	})
	if err != nil {
		return nil, workflowConnectError(err)
	}
	items := make([]*agentcomposev2.WorkflowRun, 0, len(result.Runs))
	for _, run := range result.Runs {
		item, convertErr := WorkflowRunToProto(run)
		if convertErr != nil {
			return nil, workflowInternalError(convertErr)
		}
		items = append(items, item)
	}
	return connect.NewResponse(&agentcomposev2.ListWorkflowRunsResponse{
		Runs:       items,
		TotalCount: workflowIntToUint32(result.TotalCount),
		HasMore:    result.HasMore,
		NextOffset: workflowIntToUint32(result.NextOffset),
	}), nil
}

func (h *WorkflowRunHandler) GetWorkflowNodeRun(ctx context.Context, req *connect.Request[agentcomposev2.GetWorkflowNodeRunRequest]) (*connect.Response[agentcomposev2.GetWorkflowNodeRunResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	runID, err := requiredWorkflowRunID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	nodeID := strings.TrimSpace(req.Msg.GetNodeId())
	if nodeID == "" {
		return nil, workflowInvalidArgument("node id is required")
	}
	detail, err := h.backend.GetWorkflowNodeRun(ctx, runID, nodeID)
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoNode, err := WorkflowNodeRunToProto(detail.NodeRun)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	attempts := make([]*agentcomposev2.WorkflowNodeAttempt, 0, len(detail.Attempts))
	for _, attempt := range detail.Attempts {
		item, convertErr := WorkflowNodeAttemptToProto(attempt)
		if convertErr != nil {
			return nil, workflowInternalError(convertErr)
		}
		attempts = append(attempts, item)
	}
	return connect.NewResponse(&agentcomposev2.GetWorkflowNodeRunResponse{NodeRun: protoNode, Attempts: attempts}), nil
}

func (h *WorkflowRunHandler) FollowWorkflowRunEvents(ctx context.Context, req *connect.Request[agentcomposev2.FollowWorkflowRunEventsRequest], stream *connect.ServerStream[agentcomposev2.WorkflowRunEvent]) error {
	if err := h.requireBackend(); err != nil {
		return err
	}
	if h.eventStore == nil {
		return connect.NewError(connect.CodeInternal, fmt.Errorf("workflow event store is required"))
	}
	runID, err := requiredWorkflowRunID(reqMessage(req))
	if err != nil {
		return err
	}
	detail, err := h.backend.GetWorkflowRun(ctx, runID, false)
	if err != nil {
		return workflowConnectError(err)
	}
	after, err := workflowSequence(req.Msg.GetAfterSequence())
	if err != nil {
		return err
	}

	var subscription *workflows.EventSubscription
	if req.Msg.GetFollow() && h.eventHub != nil {
		subscription = h.eventHub.Subscribe(runID)
		if subscription != nil {
			defer subscription.Close()
		}
	}
	if err := h.replayWorkflowRunEvents(ctx, runID, &after, stream); err != nil {
		return err
	}
	if !req.Msg.GetFollow() || detail.Run.Status.Terminal() {
		return nil
	}

	ticker := time.NewTicker(workflowRunPollInterval)
	defer ticker.Stop()
	var notifications <-chan workflows.WorkflowRunEvent
	if subscription != nil {
		notifications = subscription.C()
	}
	for {
		select {
		case <-ctx.Done():
			return workflowConnectError(ctx.Err())
		case _, ok := <-notifications:
			if !ok {
				notifications = nil
				continue
			}
			if err := h.replayWorkflowRunEvents(ctx, runID, &after, stream); err != nil {
				return err
			}
		case <-ticker.C:
			if err := h.replayWorkflowRunEvents(ctx, runID, &after, stream); err != nil {
				return err
			}
			current, getErr := h.backend.GetWorkflowRun(ctx, runID, false)
			if getErr != nil {
				return workflowConnectError(getErr)
			}
			if current.Run.Status.Terminal() {
				return nil
			}
		}
	}
}

func (h *WorkflowRunHandler) StopWorkflowRun(ctx context.Context, req *connect.Request[agentcomposev2.StopWorkflowRunRequest]) (*connect.Response[agentcomposev2.StopWorkflowRunResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	runID, err := requiredWorkflowRunID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	run, requested, err := h.backend.RequestStop(ctx, runID, strings.TrimSpace(req.Msg.GetReason()))
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoRun, err := WorkflowRunToProto(run)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.StopWorkflowRunResponse{Run: protoRun, StopRequested: requested}), nil
}

func (h *WorkflowRunHandler) replayWorkflowRunEvents(ctx context.Context, runID string, after *int64, stream *connect.ServerStream[agentcomposev2.WorkflowRunEvent]) error {
	for {
		previousSequence := *after
		items, err := h.eventStore.ListWorkflowRunEvents(ctx, runID, *after, workflowRunEventBatchSize)
		if err != nil {
			return workflowConnectError(err)
		}
		for _, event := range items {
			if event.Sequence <= *after {
				continue
			}
			item, convertErr := WorkflowRunEventToProto(event)
			if convertErr != nil {
				return workflowInternalError(convertErr)
			}
			if sendErr := stream.Send(item); sendErr != nil {
				return sendErr
			}
			*after = event.Sequence
		}
		if len(items) < workflowRunEventBatchSize {
			return nil
		}
		if *after == previousSequence {
			return workflowInternalError(fmt.Errorf("workflow event store returned a full batch without advancing sequence"))
		}
	}
}

func (h *WorkflowRunHandler) requireBackend() error {
	if h == nil || h.backend == nil {
		return connect.NewError(connect.CodeInternal, fmt.Errorf("workflow run backend is required"))
	}
	return nil
}

type workflowRunRequest interface {
	GetRunId() string
}

func requiredWorkflowRunID(req workflowRunRequest) (string, error) {
	if req == nil {
		return "", workflowInvalidArgument("request is required")
	}
	runID := strings.TrimSpace(req.GetRunId())
	if runID == "" {
		return "", workflowInvalidArgument("run id is required")
	}
	return runID, nil
}

func optionalWorkflowRevision(value uint64) (int64, error) {
	if value > math.MaxInt64 {
		return 0, workflowInvalidArgument("workflow revision exceeds int64")
	}
	return int64(value), nil
}

func workflowSequence(value uint64) (int64, error) {
	if value > math.MaxInt64 {
		return 0, workflowInvalidArgument("after_sequence exceeds int64")
	}
	return int64(value), nil
}

func workflowOptionalTime(field, value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, workflowInvalidArgumentError(fmt.Errorf("%s must be RFC3339: %w", field, err))
	}
	return parsed.UTC(), nil
}
