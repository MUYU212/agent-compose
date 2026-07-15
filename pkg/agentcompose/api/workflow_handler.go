package api

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"connectrpc.com/connect"

	"agent-compose/pkg/workflows"
	agentcomposev2 "agent-compose/proto/agentcompose/v2"
	"agent-compose/proto/agentcompose/v2/agentcomposev2connect"
)

const (
	defaultWorkflowPageLimit = 50
	maxWorkflowPageLimit     = 200
)

// WorkflowBackend is the use-case boundary consumed by the public Connect
// handler. Implementations own transactional draft/revision behavior; the API
// layer only validates transport values and maps domain values to protobuf.
type WorkflowBackend interface {
	CreateWorkflow(context.Context, workflows.WorkflowSpec, string) (workflows.WorkflowDetail, bool, workflows.ValidationResult, error)
	GetWorkflow(context.Context, string, bool, bool) (workflows.WorkflowDetail, error)
	ListWorkflows(context.Context, bool, int, int) ([]workflows.Workflow, error)
	UpdateWorkflowDraft(context.Context, string, workflows.WorkflowSpec, string) (workflows.WorkflowDraft, workflows.ValidationResult, bool, error)
	ValidateWorkflowDraft(context.Context, string, *workflows.WorkflowSpec) (workflows.ValidationResult, error)
	PublishWorkflow(context.Context, string, string, *bool) (workflows.PublishWorkflowResult, error)
	GetWorkflowRevision(context.Context, string, int64) (workflows.WorkflowRevision, error)
	ListWorkflowRevisions(context.Context, string, int, int) ([]workflows.WorkflowRevision, error)
	DeleteWorkflow(context.Context, string) (workflows.Workflow, bool, error)
	SetWorkflowEnabled(context.Context, string, bool) (workflows.Workflow, error)
	SetWorkflowTriggerEnabled(context.Context, string, string, bool) (workflows.WorkflowTrigger, error)
	ListWorkflowNodeTypes() []workflows.NodeDefinition
}

var _ WorkflowBackend = (*workflows.DefinitionService)(nil)
var _ agentcomposev2connect.WorkflowServiceHandler = (*WorkflowHandler)(nil)

type WorkflowHandler struct {
	backend WorkflowBackend
}

func NewWorkflowHandler(backend WorkflowBackend) *WorkflowHandler {
	return &WorkflowHandler{backend: backend}
}

func (h *WorkflowHandler) CreateWorkflow(ctx context.Context, req *connect.Request[agentcomposev2.CreateWorkflowRequest]) (*connect.Response[agentcomposev2.CreateWorkflowResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	if req == nil || req.Msg == nil || req.Msg.GetSpec() == nil {
		return nil, workflowInvalidArgument("workflow spec is required")
	}
	spec, err := WorkflowSpecFromProto(req.Msg.GetSpec())
	if err != nil {
		return nil, workflowInvalidArgumentError(err)
	}
	detail, created, _, err := h.backend.CreateWorkflow(ctx, spec, strings.TrimSpace(req.Msg.GetClientRequestId()))
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoItem, err := WorkflowToProto(detail.Workflow, detail.Draft, detail.CurrentRevision, detail.Triggers)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.CreateWorkflowResponse{Workflow: protoItem, Created: created}), nil
}

func (h *WorkflowHandler) GetWorkflow(ctx context.Context, req *connect.Request[agentcomposev2.GetWorkflowRequest]) (*connect.Response[agentcomposev2.GetWorkflowResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	detail, err := h.backend.GetWorkflow(ctx, workflowID, req.Msg.GetIncludeDraft(), true)
	if err != nil {
		return nil, workflowConnectError(err)
	}
	if !req.Msg.GetIncludeCurrentRevisionSpec() && detail.CurrentRevision != nil {
		revision := *detail.CurrentRevision
		revision.SpecJSON = ""
		detail.CurrentRevision = &revision
	}
	protoItem, err := WorkflowToProto(detail.Workflow, detail.Draft, detail.CurrentRevision, detail.Triggers)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.GetWorkflowResponse{Workflow: protoItem}), nil
}

func (h *WorkflowHandler) ListWorkflows(ctx context.Context, req *connect.Request[agentcomposev2.ListWorkflowsRequest]) (*connect.Response[agentcomposev2.ListWorkflowsResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	if req == nil || req.Msg == nil {
		return nil, workflowInvalidArgument("request is required")
	}
	offset, limit := workflowPage(req.Msg.GetOffset(), req.Msg.GetLimit())
	items, err := h.listFilteredWorkflows(ctx, strings.TrimSpace(req.Msg.GetQuery()), req.Msg.GetIncludeDeleted(), req.Msg.GetEnabledOnly())
	if err != nil {
		return nil, workflowConnectError(err)
	}
	total := len(items)
	page := workflowSlice(items, offset, limit)
	protoItems := make([]*agentcomposev2.WorkflowSummary, 0, len(page))
	for _, item := range page {
		if !item.RemovedAt.IsZero() {
			protoItems = append(protoItems, WorkflowSummaryToProto(item, nil, nil))
			continue
		}
		// Fetching the detail lets summaries expose draft hashes and node counts.
		// Implementations may satisfy this from the same snapshot/cache as List.
		detail, detailErr := h.backend.GetWorkflow(ctx, item.ID, true, true)
		if detailErr != nil {
			return nil, workflowConnectError(detailErr)
		}
		var spec *workflows.WorkflowSpec
		if detail.Draft != nil {
			decoded, decodeErr := workflows.DecodeWorkflowSpec(detail.Draft.SpecJSON)
			if decodeErr != nil {
				return nil, workflowInternalError(decodeErr)
			}
			spec = &decoded
		} else if detail.CurrentRevision != nil && detail.CurrentRevision.SpecJSON != "" {
			decoded, decodeErr := workflows.DecodeWorkflowSpec(detail.CurrentRevision.SpecJSON)
			if decodeErr != nil {
				return nil, workflowInternalError(decodeErr)
			}
			spec = &decoded
		}
		protoItems = append(protoItems, WorkflowSummaryToProto(detail.Workflow, detail.Draft, spec))
	}
	hasMore, nextOffset := workflowPageResult(offset, len(page), total)
	return connect.NewResponse(&agentcomposev2.ListWorkflowsResponse{
		Workflows:  protoItems,
		TotalCount: workflowIntToUint32(total),
		HasMore:    hasMore,
		NextOffset: workflowIntToUint32(nextOffset),
	}), nil
}

func (h *WorkflowHandler) UpdateWorkflowDraft(ctx context.Context, req *connect.Request[agentcomposev2.UpdateWorkflowDraftRequest]) (*connect.Response[agentcomposev2.UpdateWorkflowDraftResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	if req.Msg.GetSpec() == nil {
		return nil, workflowInvalidArgument("workflow spec is required")
	}
	spec, err := WorkflowSpecFromProto(req.Msg.GetSpec())
	if err != nil {
		return nil, workflowInvalidArgumentError(err)
	}
	draft, validation, unchanged, err := h.backend.UpdateWorkflowDraft(ctx, workflowID, spec, strings.TrimSpace(req.Msg.GetExpectedSpecHash()))
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoDraft, err := WorkflowDraftToProto(draft)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.UpdateWorkflowDraftResponse{
		Draft:     protoDraft,
		Issues:    WorkflowValidationIssuesToProto(validation.Issues),
		Unchanged: unchanged,
	}), nil
}

func (h *WorkflowHandler) ValidateWorkflowDraft(ctx context.Context, req *connect.Request[agentcomposev2.ValidateWorkflowDraftRequest]) (*connect.Response[agentcomposev2.ValidateWorkflowDraftResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	var candidate *workflows.WorkflowSpec
	if req.Msg.GetSpec() != nil {
		value, convertErr := WorkflowSpecFromProto(req.Msg.GetSpec())
		if convertErr != nil {
			return nil, workflowInvalidArgumentError(convertErr)
		}
		candidate = &value
	}
	validation, err := h.backend.ValidateWorkflowDraft(ctx, workflowID, candidate)
	if err != nil {
		return nil, workflowConnectError(err)
	}
	normalized, err := WorkflowSpecToProto(validation.NormalizedSpec)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.ValidateWorkflowDraftResponse{
		Valid:          validation.Valid,
		Issues:         WorkflowValidationIssuesToProto(validation.Issues),
		SpecHash:       validation.SpecHash,
		NormalizedSpec: normalized,
	}), nil
}

func (h *WorkflowHandler) PublishWorkflow(ctx context.Context, req *connect.Request[agentcomposev2.PublishWorkflowRequest]) (*connect.Response[agentcomposev2.PublishWorkflowResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	result, err := h.backend.PublishWorkflow(
		ctx,
		workflowID,
		strings.TrimSpace(req.Msg.GetExpectedSpecHash()),
		req.Msg.Enabled,
	)
	if err != nil {
		var validationErr *workflows.ValidationError
		if errors.As(err, &validationErr) {
			issues := result.Validation.Issues
			if len(issues) == 0 {
				issues = validationErr.Issues
			}
			return connect.NewResponse(&agentcomposev2.PublishWorkflowResponse{
				Issues:    WorkflowValidationIssuesToProto(issues),
				Published: false,
				Unchanged: false,
			}), nil
		}
		return nil, workflowConnectError(err)
	}
	protoRevision, err := WorkflowRevisionToProto(result.Revision, true)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	var spec *workflows.WorkflowSpec
	if result.Revision.SpecJSON != "" {
		decoded, decodeErr := workflows.DecodeWorkflowSpec(result.Revision.SpecJSON)
		if decodeErr != nil {
			return nil, workflowInternalError(decodeErr)
		}
		spec = &decoded
	}
	return connect.NewResponse(&agentcomposev2.PublishWorkflowResponse{
		Workflow:  WorkflowSummaryToProto(result.Workflow, nil, spec),
		Revision:  protoRevision,
		Issues:    WorkflowValidationIssuesToProto(result.Validation.Issues),
		Published: result.Published,
		Unchanged: result.Unchanged,
	}), nil
}

func (h *WorkflowHandler) GetWorkflowRevision(ctx context.Context, req *connect.Request[agentcomposev2.GetWorkflowRevisionRequest]) (*connect.Response[agentcomposev2.GetWorkflowRevisionResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	revisionNumber, err := requiredWorkflowRevision(req.Msg.GetRevision())
	if err != nil {
		return nil, err
	}
	revision, err := h.backend.GetWorkflowRevision(ctx, workflowID, revisionNumber)
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoRevision, err := WorkflowRevisionToProto(revision, true)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.GetWorkflowRevisionResponse{Revision: protoRevision}), nil
}

func (h *WorkflowHandler) ListWorkflowRevisions(ctx context.Context, req *connect.Request[agentcomposev2.ListWorkflowRevisionsRequest]) (*connect.Response[agentcomposev2.ListWorkflowRevisionsResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	offset, limit := workflowPage(req.Msg.GetOffset(), req.Msg.GetLimit())
	allItems := make([]workflows.WorkflowRevision, 0)
	for scanOffset := 0; ; scanOffset += maxWorkflowPageLimit {
		page, listErr := h.backend.ListWorkflowRevisions(ctx, workflowID, maxWorkflowPageLimit, scanOffset)
		if listErr != nil {
			return nil, workflowConnectError(listErr)
		}
		allItems = append(allItems, page...)
		if len(page) < maxWorkflowPageLimit {
			break
		}
	}
	total := len(allItems)
	items := workflowSlice(allItems, offset, limit)
	protoItems := make([]*agentcomposev2.WorkflowRevision, 0, len(items))
	for _, item := range items {
		value, convertErr := WorkflowRevisionToProto(item, req.Msg.GetIncludeSpec())
		if convertErr != nil {
			return nil, workflowInternalError(convertErr)
		}
		protoItems = append(protoItems, value)
	}
	hasMore, nextOffset := workflowPageResult(offset, len(items), total)
	return connect.NewResponse(&agentcomposev2.ListWorkflowRevisionsResponse{
		Revisions:  protoItems,
		TotalCount: workflowIntToUint32(total),
		HasMore:    hasMore,
		NextOffset: workflowIntToUint32(nextOffset),
	}), nil
}

func (h *WorkflowHandler) DeleteWorkflow(ctx context.Context, req *connect.Request[agentcomposev2.DeleteWorkflowRequest]) (*connect.Response[agentcomposev2.DeleteWorkflowResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	item, deleted, err := h.backend.DeleteWorkflow(ctx, workflowID)
	if err != nil {
		return nil, workflowConnectError(err)
	}
	return connect.NewResponse(&agentcomposev2.DeleteWorkflowResponse{
		Workflow: WorkflowSummaryToProto(item, nil, nil),
		Deleted:  deleted,
	}), nil
}

func (h *WorkflowHandler) SetWorkflowEnabled(ctx context.Context, req *connect.Request[agentcomposev2.SetWorkflowEnabledRequest]) (*connect.Response[agentcomposev2.SetWorkflowEnabledResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	item, err := h.backend.SetWorkflowEnabled(ctx, workflowID, req.Msg.GetEnabled())
	if err != nil {
		return nil, workflowConnectError(err)
	}
	return connect.NewResponse(&agentcomposev2.SetWorkflowEnabledResponse{Workflow: WorkflowSummaryToProto(item, nil, nil)}), nil
}

func (h *WorkflowHandler) SetWorkflowTriggerEnabled(ctx context.Context, req *connect.Request[agentcomposev2.SetWorkflowTriggerEnabledRequest]) (*connect.Response[agentcomposev2.SetWorkflowTriggerEnabledResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	workflowID, err := requiredWorkflowID(reqMessage(req))
	if err != nil {
		return nil, err
	}
	triggerID := strings.TrimSpace(req.Msg.GetTriggerId())
	if triggerID == "" {
		return nil, workflowInvalidArgument("trigger id is required")
	}
	trigger, err := h.backend.SetWorkflowTriggerEnabled(ctx, workflowID, triggerID, req.Msg.GetEnabled())
	if err != nil {
		return nil, workflowConnectError(err)
	}
	protoTrigger, err := WorkflowTriggerToProto(trigger)
	if err != nil {
		return nil, workflowInternalError(err)
	}
	return connect.NewResponse(&agentcomposev2.SetWorkflowTriggerEnabledResponse{Trigger: protoTrigger}), nil
}

func (h *WorkflowHandler) ListWorkflowNodeTypes(_ context.Context, req *connect.Request[agentcomposev2.ListWorkflowNodeTypesRequest]) (*connect.Response[agentcomposev2.ListWorkflowNodeTypesResponse], error) {
	if err := h.requireBackend(); err != nil {
		return nil, err
	}
	if req == nil || req.Msg == nil {
		return nil, workflowInvalidArgument("request is required")
	}
	query := strings.ToLower(strings.TrimSpace(req.Msg.GetQuery()))
	category := strings.ToLower(strings.TrimSpace(req.Msg.GetCategory()))
	definitions := h.backend.ListWorkflowNodeTypes()
	items := make([]*agentcomposev2.WorkflowNodeTypeDescriptor, 0, len(definitions))
	for _, definition := range definitions {
		if req.Msg.GetExcludeTriggers() && definition.Trigger {
			continue
		}
		if category != "" && strings.ToLower(string(definition.Category)) != category {
			continue
		}
		if query != "" {
			haystack := strings.ToLower(strings.Join([]string{string(definition.Type), definition.DisplayName, definition.Description}, " "))
			if !strings.Contains(haystack, query) {
				continue
			}
		}
		item, err := WorkflowNodeDefinitionToProto(definition)
		if err != nil {
			return nil, workflowInternalError(err)
		}
		items = append(items, item)
	}
	return connect.NewResponse(&agentcomposev2.ListWorkflowNodeTypesResponse{NodeTypes: items}), nil
}

func (h *WorkflowHandler) listFilteredWorkflows(ctx context.Context, query string, includeDeleted, enabledOnly bool) ([]workflows.Workflow, error) {
	query = strings.ToLower(strings.TrimSpace(query))
	items := make([]workflows.Workflow, 0)
	for offset := 0; ; offset += maxWorkflowPageLimit {
		page, err := h.backend.ListWorkflows(ctx, includeDeleted, maxWorkflowPageLimit, offset)
		if err != nil {
			return nil, err
		}
		for _, item := range page {
			if enabledOnly && !item.Enabled {
				continue
			}
			if query != "" {
				haystack := strings.ToLower(strings.Join([]string{item.ID, item.Name, item.Description}, " "))
				if !strings.Contains(haystack, query) {
					continue
				}
			}
			items = append(items, item)
		}
		if len(page) < maxWorkflowPageLimit {
			break
		}
	}
	return items, nil
}

func (h *WorkflowHandler) requireBackend() error {
	if h == nil || h.backend == nil {
		return connect.NewError(connect.CodeInternal, fmt.Errorf("workflow backend is required"))
	}
	return nil
}

type workflowRequest interface {
	GetWorkflowId() string
}

func reqMessage[T any](req *connect.Request[T]) *T {
	if req == nil {
		return nil
	}
	return req.Msg
}

func requiredWorkflowID(req workflowRequest) (string, error) {
	if req == nil {
		return "", workflowInvalidArgument("request is required")
	}
	workflowID := strings.TrimSpace(req.GetWorkflowId())
	if workflowID == "" {
		return "", workflowInvalidArgument("workflow id is required")
	}
	return workflowID, nil
}

func requiredWorkflowRevision(value uint64) (int64, error) {
	if value == 0 {
		return 0, workflowInvalidArgument("workflow revision is required")
	}
	if value > math.MaxInt64 {
		return 0, workflowInvalidArgument("workflow revision exceeds int64")
	}
	return int64(value), nil
}

func workflowPage(offsetValue, limitValue uint32) (int, int) {
	offset := int(offsetValue)
	limit := int(limitValue)
	if limit <= 0 {
		limit = defaultWorkflowPageLimit
	}
	if limit > maxWorkflowPageLimit {
		limit = maxWorkflowPageLimit
	}
	return offset, limit
}

func workflowPageResult(offset, count, total int) (bool, int) {
	if total < 0 {
		total = 0
	}
	next := offset + count
	if next < total {
		return true, next
	}
	return false, 0
}

func workflowSlice[T any](items []T, offset, limit int) []T {
	if offset < 0 {
		offset = 0
	}
	if limit < 0 {
		limit = 0
	}
	if offset >= len(items) || limit == 0 {
		return nil
	}
	end := offset + limit
	if end < offset || end > len(items) {
		end = len(items)
	}
	return items[offset:end]
}

func workflowConnectError(err error) error {
	if err == nil {
		return nil
	}
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		return connectErr
	}
	var validationErr *workflows.ValidationError
	if errors.As(err, &validationErr) {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	return ConnectErrorForDomain(err)
}

func workflowInvalidArgument(message string) error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New(message))
}

func workflowInvalidArgumentError(err error) error {
	return connect.NewError(connect.CodeInvalidArgument, err)
}

func workflowInternalError(err error) error {
	return connect.NewError(connect.CodeInternal, err)
}
