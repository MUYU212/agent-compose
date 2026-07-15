package workflows_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/storage/configstore"
	"agent-compose/pkg/workflows"
)

func TestDefinitionServiceDraftValidatePublishAndImmutableRevision(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	service, err := workflows.NewDefinitionService(store, nil, nil)
	if err != nil {
		t.Fatalf("NewDefinitionService() error = %v", err)
	}

	detail, created, validation, err := service.CreateWorkflow(ctx, basicWorkflowSpec("first"), "request-1")
	if err != nil || !created || !validation.Valid {
		t.Fatalf("CreateWorkflow() detail=%#v created=%v validation=%#v error=%v", detail, created, validation, err)
	}
	duplicate, created, _, err := service.CreateWorkflow(ctx, basicWorkflowSpec("ignored"), "request-1")
	if err != nil || created || duplicate.Workflow.ID != detail.Workflow.ID {
		t.Fatalf("idempotent CreateWorkflow() detail=%#v created=%v error=%v", duplicate, created, err)
	}

	disabled := false
	published, err := service.PublishWorkflow(ctx, detail.Workflow.ID, detail.Draft.SpecHash, &disabled)
	if err != nil || !published.Published || published.Revision.Revision != 1 || !published.Validation.Valid || published.Workflow.Enabled {
		t.Fatalf("PublishWorkflow() result=%#v error=%v", published, err)
	}
	enabled := true
	unchangedPublish, err := service.PublishWorkflow(ctx, detail.Workflow.ID, detail.Draft.SpecHash, &enabled)
	if err != nil || !unchangedPublish.Unchanged || !unchangedPublish.Workflow.Enabled {
		t.Fatalf("idempotent PublishWorkflow() result=%#v error=%v", unchangedPublish, err)
	}
	revisionOneJSON := published.Revision.SpecJSON

	updatedSpec := basicWorkflowSpec("second")
	updatedSpec.Nodes[1].Config = json.RawMessage(`{"message":"changed"}`)
	draft, updateValidation, unchanged, err := service.UpdateWorkflowDraft(ctx, detail.Workflow.ID, updatedSpec, detail.Draft.SpecHash)
	if err != nil || unchanged || !updateValidation.Valid || draft.SpecHash == detail.Draft.SpecHash {
		t.Fatalf("UpdateWorkflowDraft() draft=%#v validation=%#v unchanged=%v error=%v", draft, updateValidation, unchanged, err)
	}
	second, err := service.PublishWorkflow(ctx, detail.Workflow.ID, draft.SpecHash, nil)
	if err != nil || second.Revision.Revision != 2 {
		t.Fatalf("second PublishWorkflow() result=%#v error=%v", second, err)
	}
	storedFirst, err := service.GetWorkflowRevision(ctx, detail.Workflow.ID, 1)
	if err != nil || storedFirst.SpecJSON != revisionOneJSON {
		t.Fatalf("immutable revision one=%#v error=%v", storedFirst, err)
	}
}

func TestDefinitionServiceValidatesAgentAndActionReferences(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	actions := workflows.NewActionRegistry()
	service, err := workflows.NewDefinitionService(store, nil, actions)
	if err != nil {
		t.Fatalf("NewDefinitionService() error = %v", err)
	}

	spec := referencedWorkflowSpec()
	validation, err := service.ValidateWorkflowDraft(ctx, "", &spec)
	if err != nil || validation.Valid || !hasIssue(validation, "unknown_agent") || !hasIssue(validation, "unknown_action_provider") {
		t.Fatalf("unresolved validation=%#v error=%v", validation, err)
	}
	if _, err := store.CreateAgentDefinition(ctx, domain.AgentDefinition{
		ID: "analysis-agent", Name: "Analysis", Enabled: true, Provider: "codex", ConfigJSON: `{}`,
	}); err != nil {
		t.Fatalf("CreateAgentDefinition() error = %v", err)
	}
	if err := actions.Register("mock", actionProviderFunc(func(context.Context, workflows.ActionRequest) (any, error) {
		return map[string]any{"sent": true}, nil
	})); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	validation, err = service.ValidateWorkflowDraft(ctx, "", &spec)
	if err != nil || !validation.Valid {
		t.Fatalf("resolved validation=%#v error=%v", validation, err)
	}

	detail, _, _, err := service.CreateWorkflow(ctx, spec, "")
	if err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}
	broken := spec
	broken.Nodes[1].Config = json.RawMessage(`{"agent_definition_id":"missing"}`)
	draft, _, _, err := service.UpdateWorkflowDraft(ctx, detail.Workflow.ID, broken, detail.Draft.SpecHash)
	if err != nil {
		t.Fatalf("UpdateWorkflowDraft() error = %v", err)
	}
	result, err := service.PublishWorkflow(ctx, detail.Workflow.ID, draft.SpecHash, nil)
	var validationError *workflows.ValidationError
	if !errors.As(err, &validationError) || result.Validation.Valid || !hasIssue(result.Validation, "unknown_agent") {
		t.Fatalf("invalid PublishWorkflow() result=%#v error=%v", result, err)
	}
}

func TestDefinitionServiceEnablingScheduledTriggerComputesNextFire(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	service, err := workflows.NewDefinitionService(store, nil, nil)
	if err != nil {
		t.Fatalf("NewDefinitionService() error = %v", err)
	}
	spec := workflows.WorkflowSpec{
		Name:  "interval",
		Nodes: []workflows.NodeSpec{{ID: "interval", Type: workflows.NodeTypeInterval}},
		Triggers: []workflows.WorkflowTriggerSpec{{
			ID: "interval-trigger", NodeID: "interval", Kind: workflows.TriggerKindInterval,
			Enabled: false, Config: json.RawMessage(`{"interval_ms":1000}`),
		}},
	}
	detail, _, validation, err := service.CreateWorkflow(ctx, spec, "")
	if err != nil || !validation.Valid {
		t.Fatalf("CreateWorkflow() detail=%#v validation=%#v error=%v", detail, validation, err)
	}
	if _, err := service.PublishWorkflow(ctx, detail.Workflow.ID, detail.Draft.SpecHash, nil); err != nil {
		t.Fatalf("PublishWorkflow() error = %v", err)
	}
	trigger, err := service.SetWorkflowTriggerEnabled(ctx, detail.Workflow.ID, "interval-trigger", true)
	if err != nil || !trigger.Enabled || trigger.NextFireAt.IsZero() {
		t.Fatalf("SetWorkflowTriggerEnabled() trigger=%#v error=%v", trigger, err)
	}
}

func TestDefinitionServiceEventTriggersDoNotReplayBeforePublicationOrEnablement(t *testing.T) {
	ctx := context.Background()
	store := newDefinitionServiceStore(t)
	service, err := workflows.NewDefinitionService(store, nil, nil)
	if err != nil {
		t.Fatalf("NewDefinitionService() error = %v", err)
	}
	beforePublish, err := store.CreateEvent(ctx, domain.TopicEventRecord{
		ID: "before-publish", Topic: "incident.before", Source: domain.TopicEventSourceWebhook,
		PayloadJSON: `{}`, DispatchStatus: domain.TopicEventDispatchPending,
	})
	if err != nil {
		t.Fatalf("CreateEvent(before publish) error = %v", err)
	}
	spec := workflows.WorkflowSpec{
		Name: "durable triggers",
		Nodes: []workflows.NodeSpec{
			{ID: "event", Type: workflows.NodeTypeEvent, Config: json.RawMessage(`{"topic":"incident.*"}`)},
			{ID: "webhook", Type: workflows.NodeTypeWebhook, Config: json.RawMessage(`{"path":"hooks/incident"}`)},
		},
		Triggers: []workflows.WorkflowTriggerSpec{
			{ID: "event-trigger", NodeID: "event", Kind: workflows.TriggerKindEvent, Enabled: true, Config: json.RawMessage(`{"topic":"incident.*"}`)},
			{ID: "webhook-trigger", NodeID: "webhook", Kind: workflows.TriggerKindWebhook, Enabled: true, Config: json.RawMessage(`{"path":"hooks/incident"}`)},
		},
	}
	detail, _, validation, err := service.CreateWorkflow(ctx, spec, "")
	if err != nil || !validation.Valid {
		t.Fatalf("CreateWorkflow() detail=%#v validation=%#v error=%v", detail, validation, err)
	}
	if _, err := service.PublishWorkflow(ctx, detail.Workflow.ID, detail.Draft.SpecHash, nil); err != nil {
		t.Fatalf("PublishWorkflow() error = %v", err)
	}
	triggers, err := store.ListWorkflowTriggers(ctx, detail.Workflow.ID, false)
	if err != nil || len(triggers) != 2 {
		t.Fatalf("ListWorkflowTriggers() triggers=%#v error=%v", triggers, err)
	}
	for _, trigger := range triggers {
		if trigger.StartSequence != beforePublish.Sequence {
			t.Fatalf("published trigger %s start sequence = %d, want %d", trigger.ID, trigger.StartSequence, beforePublish.Sequence)
		}
		if _, err := service.SetWorkflowTriggerEnabled(ctx, detail.Workflow.ID, trigger.ID, false); err != nil {
			t.Fatalf("disable trigger %s: %v", trigger.ID, err)
		}
	}
	whileDisabled, err := store.CreateEvent(ctx, domain.TopicEventRecord{
		ID: "while-disabled", Topic: "incident.disabled", Source: domain.TopicEventSourceWebhook,
		PayloadJSON: `{}`, DispatchStatus: domain.TopicEventDispatchPending,
	})
	if err != nil {
		t.Fatalf("CreateEvent(while disabled) error = %v", err)
	}
	eventTrigger, err := service.SetWorkflowTriggerEnabled(ctx, detail.Workflow.ID, "event-trigger", true)
	if err != nil || eventTrigger.StartSequence != whileDisabled.Sequence {
		t.Fatalf("enable event trigger=%#v error=%v", eventTrigger, err)
	}
	afterEventEnable, err := store.CreateEvent(ctx, domain.TopicEventRecord{
		ID: "after-event-enable", Topic: "incident.enabled", Source: domain.TopicEventSourceWebhook,
		PayloadJSON: `{}`, DispatchStatus: domain.TopicEventDispatchPending,
	})
	if err != nil {
		t.Fatalf("CreateEvent(after event enable) error = %v", err)
	}
	webhookTrigger, err := service.SetWorkflowTriggerEnabled(ctx, detail.Workflow.ID, "webhook-trigger", true)
	if err != nil || webhookTrigger.StartSequence != afterEventEnable.Sequence {
		t.Fatalf("enable webhook trigger=%#v error=%v", webhookTrigger, err)
	}
	latest, err := store.CreateEvent(ctx, domain.TopicEventRecord{
		ID: "after-both-enabled", Topic: "incident.latest", Source: domain.TopicEventSourceWebhook,
		PayloadJSON: `{}`, DispatchStatus: domain.TopicEventDispatchPending,
	})
	if err != nil {
		t.Fatalf("CreateEvent(after both enabled) error = %v", err)
	}
	idempotent, err := service.SetWorkflowTriggerEnabled(ctx, detail.Workflow.ID, "event-trigger", true)
	if err != nil || idempotent.StartSequence != whileDisabled.Sequence || idempotent.StartSequence == latest.Sequence {
		t.Fatalf("idempotent enable event trigger=%#v error=%v", idempotent, err)
	}
}

func newDefinitionServiceStore(t *testing.T) *configstore.ConfigStore {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "workflow-service.db"))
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

func basicWorkflowSpec(name string) workflows.WorkflowSpec {
	return workflows.WorkflowSpec{
		Name: name,
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "log", Type: workflows.NodeTypeLog},
		},
		Edges:    []workflows.EdgeSpec{{ID: "trigger-log", SourceNodeID: "trigger", TargetNodeID: "log"}},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
}

func referencedWorkflowSpec() workflows.WorkflowSpec {
	return workflows.WorkflowSpec{
		Name: "references",
		Nodes: []workflows.NodeSpec{
			{ID: "trigger", Type: workflows.NodeTypeManual},
			{ID: "agent", Type: workflows.NodeTypeAgent, Config: json.RawMessage(`{"agent_definition_id":"analysis-agent"}`)},
			{ID: "action", Type: workflows.NodeTypeAction, Config: json.RawMessage(`{"provider":"mock","action":"send"}`)},
		},
		Edges: []workflows.EdgeSpec{
			{ID: "trigger-agent", SourceNodeID: "trigger", TargetNodeID: "agent"},
			{ID: "agent-action", SourceNodeID: "agent", TargetNodeID: "action"},
		},
		Triggers: []workflows.WorkflowTriggerSpec{{ID: "manual", NodeID: "trigger", Kind: workflows.TriggerKindManual, Enabled: true}},
	}
}

func hasIssue(result workflows.ValidationResult, code string) bool {
	for _, issue := range result.Issues {
		if issue.Code == code {
			return true
		}
	}
	return false
}

type actionProviderFunc func(context.Context, workflows.ActionRequest) (any, error)

func (f actionProviderFunc) ExecuteAction(ctx context.Context, request workflows.ActionRequest) (any, error) {
	return f(ctx, request)
}
