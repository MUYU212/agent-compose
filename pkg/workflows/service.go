package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	domain "agent-compose/pkg/model"
)

// DefinitionStore is the persistence boundary used by DefinitionService. The
// configstore.ConfigStore satisfies it directly.
type DefinitionStore interface {
	CreateWorkflowWithDraft(context.Context, Workflow, WorkflowDraft) (Workflow, WorkflowDraft, error)
	GetWorkflow(context.Context, string) (Workflow, error)
	GetWorkflowIncludingRemoved(context.Context, string) (Workflow, error)
	ListWorkflows(context.Context, bool, int, int) ([]Workflow, error)
	UpdateWorkflow(context.Context, Workflow) (Workflow, error)
	SetWorkflowEnabled(context.Context, string, bool) error
	MarkWorkflowRemoved(context.Context, string) error
	SaveWorkflowDraft(context.Context, WorkflowDraft, int64) (WorkflowDraft, error)
	GetWorkflowDraft(context.Context, string) (WorkflowDraft, error)
	PublishWorkflowWithEnabled(context.Context, string, int64, WorkflowRevision, []WorkflowTrigger, *bool) (WorkflowRevision, bool, error)
	GetWorkflowRevision(context.Context, string, int64) (WorkflowRevision, error)
	ListWorkflowRevisions(context.Context, string, int, int) ([]WorkflowRevision, error)
	ListWorkflowTriggers(context.Context, string, bool) ([]WorkflowTrigger, error)
	SetWorkflowTriggerEnabled(context.Context, string, string, bool) error
	MarkWorkflowTriggerFired(context.Context, string, string, time.Time, time.Time) (bool, error)
	LatestWorkflowSourceEventSequence(context.Context) (int64, error)
	GetAgentDefinition(context.Context, string) (domain.AgentDefinition, error)
}

type WorkflowDetail struct {
	Workflow        Workflow
	Draft           *WorkflowDraft
	CurrentRevision *WorkflowRevision
	Triggers        []WorkflowTrigger
}

type PublishWorkflowResult struct {
	Workflow   Workflow
	Revision   WorkflowRevision
	Validation ValidationResult
	Published  bool
	Unchanged  bool
}

type DefinitionService struct {
	store   DefinitionStore
	catalog *NodeCatalog
	actions *ActionRegistry
	now     func() time.Time
}

func NewDefinitionService(store DefinitionStore, catalog *NodeCatalog, actions *ActionRegistry) (*DefinitionService, error) {
	if store == nil {
		return nil, fmt.Errorf("workflow definition store is required")
	}
	if catalog == nil {
		catalog = NewBuiltinNodeCatalog()
	}
	if actions == nil {
		actions = NewActionRegistry()
	}
	return &DefinitionService{
		store:   store,
		catalog: catalog,
		actions: actions,
		now:     func() time.Time { return time.Now().UTC() },
	}, nil
}

func (s *DefinitionService) CreateWorkflow(
	ctx context.Context,
	spec WorkflowSpec,
	clientRequestID string,
) (WorkflowDetail, bool, ValidationResult, error) {
	if s == nil || s.store == nil {
		return WorkflowDetail{}, false, ValidationResult{}, fmt.Errorf("workflow definition service is unavailable")
	}
	normalized := NormalizeWorkflowSpec(spec)
	encoded, err := EncodeWorkflowSpec(normalized)
	if err != nil {
		return WorkflowDetail{}, false, ValidationResult{}, err
	}
	hash, err := WorkflowSpecHash(normalized)
	if err != nil {
		return WorkflowDetail{}, false, ValidationResult{}, err
	}
	workflowID := NewWorkflowID()
	if clientRequestID = strings.TrimSpace(clientRequestID); clientRequestID != "" {
		workflowID, err = StableWorkflowID("client-request", clientRequestID)
		if err != nil {
			return WorkflowDetail{}, false, ValidationResult{}, err
		}
		if existing, getErr := s.store.GetWorkflow(ctx, workflowID); getErr == nil {
			detail, detailErr := s.GetWorkflow(ctx, existing.ID, true, true)
			return detail, false, s.validateReferences(ctx, normalized), detailErr
		} else if !errors.Is(getErr, domain.ErrNotFound) {
			return WorkflowDetail{}, false, ValidationResult{}, getErr
		}
	}
	workflow, draft, err := s.store.CreateWorkflowWithDraft(ctx, Workflow{
		ID:          workflowID,
		Name:        normalized.Name,
		Description: normalized.Description,
		Enabled:     true,
	}, WorkflowDraft{SpecHash: hash, SpecJSON: encoded})
	if err != nil {
		return WorkflowDetail{}, false, ValidationResult{}, err
	}
	return WorkflowDetail{Workflow: workflow, Draft: &draft}, true, s.validateReferences(ctx, normalized), nil
}

func (s *DefinitionService) GetWorkflow(ctx context.Context, workflowID string, includeDraft, includeCurrentRevision bool) (WorkflowDetail, error) {
	workflow, err := s.store.GetWorkflow(ctx, workflowID)
	if err != nil {
		return WorkflowDetail{}, err
	}
	detail := WorkflowDetail{Workflow: workflow}
	if includeDraft {
		draft, draftErr := s.store.GetWorkflowDraft(ctx, workflowID)
		if draftErr != nil {
			return WorkflowDetail{}, draftErr
		}
		detail.Draft = &draft
	}
	if includeCurrentRevision && workflow.CurrentRevision > 0 {
		revision, revisionErr := s.store.GetWorkflowRevision(ctx, workflowID, workflow.CurrentRevision)
		if revisionErr != nil {
			return WorkflowDetail{}, revisionErr
		}
		detail.CurrentRevision = &revision
	}
	triggers, err := s.store.ListWorkflowTriggers(ctx, workflowID, false)
	if err != nil {
		return WorkflowDetail{}, err
	}
	detail.Triggers = triggers
	return detail, nil
}

func (s *DefinitionService) ListWorkflows(ctx context.Context, includeRemoved bool, limit, offset int) ([]Workflow, error) {
	return s.store.ListWorkflows(ctx, includeRemoved, limit, offset)
}

func (s *DefinitionService) UpdateWorkflowDraft(
	ctx context.Context,
	workflowID string,
	spec WorkflowSpec,
	expectedSpecHash string,
) (WorkflowDraft, ValidationResult, bool, error) {
	workflowID = strings.TrimSpace(workflowID)
	current, err := s.store.GetWorkflowDraft(ctx, workflowID)
	if err != nil {
		return WorkflowDraft{}, ValidationResult{}, false, err
	}
	if expectedSpecHash = strings.TrimSpace(expectedSpecHash); expectedSpecHash != "" && current.SpecHash != expectedSpecHash {
		return WorkflowDraft{}, ValidationResult{}, false, domain.ResourceError(
			domain.ErrConflict, "workflow draft", workflowID, "workflow draft changed concurrently", nil,
		)
	}
	normalized := NormalizeWorkflowSpec(spec)
	encoded, err := EncodeWorkflowSpec(normalized)
	if err != nil {
		return WorkflowDraft{}, ValidationResult{}, false, err
	}
	hash, err := WorkflowSpecHash(normalized)
	if err != nil {
		return WorkflowDraft{}, ValidationResult{}, false, err
	}
	validation := s.validateReferences(ctx, normalized)
	if current.SpecHash == hash {
		return current, validation, true, nil
	}
	draft, err := s.store.SaveWorkflowDraft(ctx, WorkflowDraft{
		WorkflowID: workflowID,
		SpecHash:   hash,
		SpecJSON:   encoded,
	}, current.Version)
	if err != nil {
		return WorkflowDraft{}, ValidationResult{}, false, err
	}
	workflow, err := s.store.GetWorkflow(ctx, workflowID)
	if err != nil {
		return WorkflowDraft{}, ValidationResult{}, false, err
	}
	workflow.Name = normalized.Name
	workflow.Description = normalized.Description
	if _, err := s.store.UpdateWorkflow(ctx, workflow); err != nil {
		return WorkflowDraft{}, ValidationResult{}, false, err
	}
	return draft, validation, false, nil
}

// ValidateWorkflowDraft validates either a supplied candidate or the persisted
// draft when candidate is nil. It does not mutate stored state.
func (s *DefinitionService) ValidateWorkflowDraft(ctx context.Context, workflowID string, candidate *WorkflowSpec) (ValidationResult, error) {
	if candidate != nil {
		return s.validateReferences(ctx, *candidate), nil
	}
	draft, err := s.store.GetWorkflowDraft(ctx, strings.TrimSpace(workflowID))
	if err != nil {
		return ValidationResult{}, err
	}
	spec, err := DecodeWorkflowSpec(draft.SpecJSON)
	if err != nil {
		return ValidationResult{}, err
	}
	return s.validateReferences(ctx, spec), nil
}

func (s *DefinitionService) PublishWorkflow(
	ctx context.Context,
	workflowID, expectedSpecHash string,
	enabled *bool,
) (PublishWorkflowResult, error) {
	workflowID = strings.TrimSpace(workflowID)
	draft, err := s.store.GetWorkflowDraft(ctx, workflowID)
	if err != nil {
		return PublishWorkflowResult{}, err
	}
	if expectedSpecHash = strings.TrimSpace(expectedSpecHash); expectedSpecHash != "" && draft.SpecHash != expectedSpecHash {
		return PublishWorkflowResult{}, domain.ResourceError(
			domain.ErrConflict, "workflow draft", workflowID, "workflow draft changed concurrently", nil,
		)
	}
	spec, err := DecodeWorkflowSpec(draft.SpecJSON)
	if err != nil {
		return PublishWorkflowResult{}, err
	}
	validation := s.validateReferences(ctx, spec)
	if !validation.Valid {
		return PublishWorkflowResult{Validation: validation}, &ValidationError{Issues: validation.Issues}
	}
	triggers, err := s.projectTriggers(ctx, workflowID, validation.NormalizedSpec)
	if err != nil {
		return PublishWorkflowResult{}, err
	}
	revision, published, err := s.store.PublishWorkflowWithEnabled(ctx, workflowID, draft.Version, WorkflowRevision{
		WorkflowID: workflowID,
		SpecHash:   validation.SpecHash,
		SpecJSON:   draft.SpecJSON,
	}, triggers, enabled)
	if err != nil {
		return PublishWorkflowResult{}, err
	}
	workflow, err := s.store.GetWorkflow(ctx, workflowID)
	if err != nil {
		return PublishWorkflowResult{}, err
	}
	return PublishWorkflowResult{
		Workflow: workflow, Revision: revision, Validation: validation,
		Published: published, Unchanged: !published,
	}, nil
}

func (s *DefinitionService) GetWorkflowRevision(ctx context.Context, workflowID string, revision int64) (WorkflowRevision, error) {
	return s.store.GetWorkflowRevision(ctx, workflowID, revision)
}

func (s *DefinitionService) ListWorkflowRevisions(ctx context.Context, workflowID string, limit, offset int) ([]WorkflowRevision, error) {
	return s.store.ListWorkflowRevisions(ctx, workflowID, limit, offset)
}

func (s *DefinitionService) DeleteWorkflow(ctx context.Context, workflowID string) (Workflow, bool, error) {
	workflow, err := s.store.GetWorkflowIncludingRemoved(ctx, workflowID)
	if err != nil {
		return Workflow{}, false, err
	}
	if !workflow.RemovedAt.IsZero() {
		return workflow, false, nil
	}
	if err := s.store.MarkWorkflowRemoved(ctx, workflowID); err != nil {
		return Workflow{}, false, err
	}
	workflow, err = s.store.GetWorkflowIncludingRemoved(ctx, workflowID)
	return workflow, err == nil, err
}

func (s *DefinitionService) SetWorkflowEnabled(ctx context.Context, workflowID string, enabled bool) (Workflow, error) {
	if err := s.store.SetWorkflowEnabled(ctx, workflowID, enabled); err != nil {
		return Workflow{}, err
	}
	return s.store.GetWorkflow(ctx, workflowID)
}

func (s *DefinitionService) SetWorkflowTriggerEnabled(ctx context.Context, workflowID, triggerID string, enabled bool) (WorkflowTrigger, error) {
	if err := s.store.SetWorkflowTriggerEnabled(ctx, workflowID, triggerID, enabled); err != nil {
		return WorkflowTrigger{}, err
	}
	triggers, err := s.store.ListWorkflowTriggers(ctx, workflowID, false)
	if err != nil {
		return WorkflowTrigger{}, err
	}
	for _, trigger := range triggers {
		if trigger.ID == strings.TrimSpace(triggerID) {
			if enabled && (trigger.Kind == TriggerKindCron || trigger.Kind == TriggerKindInterval) {
				next, nextErr := NextWorkflowTriggerFire(s.now().UTC(), trigger.Kind, json.RawMessage(trigger.ConfigJSON))
				if nextErr != nil {
					return WorkflowTrigger{}, nextErr
				}
				updated, markErr := s.store.MarkWorkflowTriggerFired(ctx, workflowID, triggerID, time.Time{}, next)
				if markErr != nil {
					return WorkflowTrigger{}, markErr
				}
				if updated {
					trigger.NextFireAt = next
					trigger.LastFiredAt = time.Time{}
					trigger.UpdatedAt = s.now().UTC()
				}
			}
			return trigger, nil
		}
	}
	return WorkflowTrigger{}, domain.ResourceError(domain.ErrNotFound, "workflow trigger", workflowID+"/"+triggerID, "workflow trigger not found", nil)
}

func (s *DefinitionService) ListWorkflowNodeTypes() []NodeDefinition {
	if s == nil || s.catalog == nil {
		return nil
	}
	return s.catalog.List()
}

func (s *DefinitionService) validateReferences(ctx context.Context, spec WorkflowSpec) ValidationResult {
	result := ValidateWorkflowSpec(spec, s.catalog)
	for index, node := range result.NormalizedSpec.Nodes {
		config, err := DecodeNodeConfig(node)
		if err != nil {
			continue
		}
		path := fmt.Sprintf("nodes[%d].config", index)
		switch node.Type {
		case NodeTypeAgent:
			agentID := configString(config, "agent_definition_id")
			if agentID == "" {
				continue
			}
			agent, getErr := s.store.GetAgentDefinition(ctx, agentID)
			if getErr != nil {
				result.Issues = append(result.Issues, ValidationIssue{Path: path + ".agent_definition_id", Code: "unknown_agent", Message: fmt.Sprintf("agent definition %q is unavailable: %v", agentID, getErr), Severity: ValidationSeverityError, NodeID: node.ID})
				continue
			}
			if !agent.Enabled || !agent.DeletedAt.IsZero() {
				result.Issues = append(result.Issues, ValidationIssue{Path: path + ".agent_definition_id", Code: "agent_disabled", Message: fmt.Sprintf("agent definition %q is disabled", agentID), Severity: ValidationSeverityError, NodeID: node.ID})
			}
		case NodeTypeAction, NodeTypeCapability:
			providerName := configString(config, "provider")
			field := "provider"
			if node.Type == NodeTypeCapability {
				providerName = configString(config, "capability_id")
				field = "capability_id"
			}
			if providerName != "" {
				if _, ok := s.actions.Lookup(providerName); !ok {
					result.Issues = append(result.Issues, ValidationIssue{Path: path + "." + field, Code: "unknown_action_provider", Message: fmt.Sprintf("workflow action provider %q is not registered", providerName), Severity: ValidationSeverityError, NodeID: node.ID})
				}
			}
		}
	}
	sortValidationIssues(result.Issues)
	result.Valid = !hasValidationErrors(result.Issues)
	return result
}

func (s *DefinitionService) projectTriggers(ctx context.Context, workflowID string, spec WorkflowSpec) ([]WorkflowTrigger, error) {
	highWater, err := s.store.LatestWorkflowSourceEventSequence(ctx)
	if err != nil {
		return nil, err
	}
	now := s.now().UTC()
	items := make([]WorkflowTrigger, 0, len(spec.Triggers))
	for _, trigger := range spec.Triggers {
		configJSON := string(trigger.Config)
		if !json.Valid(trigger.Config) {
			return nil, fmt.Errorf("workflow trigger %s config is invalid", trigger.ID)
		}
		item := WorkflowTrigger{
			WorkflowID: workflowID,
			ID:         trigger.ID,
			NodeID:     trigger.NodeID,
			Name:       trigger.Name,
			Kind:       trigger.Kind,
			Enabled:    trigger.Enabled,
			ConfigJSON: configJSON,
			UpdatedAt:  now,
		}
		// Both event and webhook triggers consume the same durable source-event
		// log. Pin them to the publication high-water mark so publishing a new
		// workflow revision never replays historical deliveries.
		if trigger.Kind == TriggerKindEvent || trigger.Kind == TriggerKindWebhook {
			item.StartSequence = highWater
		}
		if trigger.Enabled && (trigger.Kind == TriggerKindCron || trigger.Kind == TriggerKindInterval) {
			next, nextErr := NextWorkflowTriggerFire(now, trigger.Kind, trigger.Config)
			if nextErr != nil {
				return nil, fmt.Errorf("schedule workflow trigger %s: %w", trigger.ID, nextErr)
			}
			item.NextFireAt = next
		}
		items = append(items, item)
	}
	return items, nil
}
