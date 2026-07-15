package configstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workflows"
)

func TestWorkflowSchemaIncludesAllDurableDomains(t *testing.T) {
	store := newWorkflowTestStore(t)
	ctx := context.Background()
	for _, table := range []string{
		"workflow",
		"workflow_draft",
		"workflow_revision",
		"workflow_trigger",
		"workflow_run",
		"workflow_node_run",
		"workflow_node_attempt",
		"workflow_run_event",
		"workflow_sandbox_binding",
		"workflow_event_delivery",
		"workflow_event_cursor",
	} {
		var count int
		if err := store.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&count); err != nil {
			t.Fatalf("query workflow table %s: %v", table, err)
		}
		if count != 1 {
			t.Fatalf("workflow table %s count = %d, want 1", table, count)
		}
	}
	for table, columns := range map[string][]string{
		"workflow_trigger":      {"trigger_id", "start_sequence", "next_fire_at"},
		"workflow_run":          {"client_request_id", "event_chain_depth", "cancel_requested_at", "input_artifact_ref", "output_artifact_ref"},
		"workflow_node_run":     {"lease_owner", "lease_until", "ready_at", "input_artifact_ref"},
		"workflow_node_attempt": {"execution_id", "idempotency_key", "artifacts_json", "input_artifact_ref", "artifact_ref"},
		"workflow_run_event":    {"sequence", "run_status", "node_status"},
	} {
		types, err := TableColumnTypes(ctx, store.DB(), table)
		if err != nil {
			t.Fatalf("TableColumnTypes(%s) error = %v", table, err)
		}
		for _, column := range columns {
			if _, ok := types[column]; !ok {
				t.Fatalf("workflow table %s missing column %s", table, column)
			}
		}
	}
}

func TestWorkflowDefinitionDraftAndImmutablePublish(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)

	workflow, err := store.CreateWorkflow(ctx, workflows.Workflow{ID: "workflow-1", Name: "Incident response", Enabled: true})
	if err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}
	if workflow.CurrentRevision != 0 || workflow.DraftVersion != 0 {
		t.Fatalf("created workflow = %#v", workflow)
	}

	draft, err := store.SaveWorkflowDraft(ctx, workflows.WorkflowDraft{
		WorkflowID: workflow.ID,
		SpecHash:   "hash-1",
		SpecJSON:   `{"nodes":[],"edges":[],"triggers":[],"settings":{}}`,
	}, 0)
	if err != nil {
		t.Fatalf("SaveWorkflowDraft() error = %v", err)
	}
	if draft.Version != 1 || draft.CreatedAt.IsZero() || draft.UpdatedAt.IsZero() {
		t.Fatalf("saved draft = %#v", draft)
	}
	if _, err := store.SaveWorkflowDraft(ctx, workflows.WorkflowDraft{
		WorkflowID: workflow.ID,
		SpecHash:   "stale",
		SpecJSON:   `{}`,
	}, 0); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("stale SaveWorkflowDraft() error = %v, want conflict", err)
	}

	revision, created, err := store.PublishWorkflow(ctx, workflow.ID, draft.Version, workflows.WorkflowRevision{}, []workflows.WorkflowTrigger{{
		ID: "manual", NodeID: "start", Name: "Start", Kind: workflows.TriggerKindManual, Enabled: true, ConfigJSON: `{}`,
	}})
	if err != nil {
		t.Fatalf("PublishWorkflow() error = %v", err)
	}
	if !created || revision.Revision != 1 || revision.SpecHash != draft.SpecHash {
		t.Fatalf("published revision = %#v created=%v", revision, created)
	}
	current, err := store.GetWorkflow(ctx, workflow.ID)
	if err != nil || current.CurrentRevision != 1 || current.SpecHash != draft.SpecHash {
		t.Fatalf("GetWorkflow() = %#v error=%v", current, err)
	}
	triggers, err := store.ListWorkflowTriggers(ctx, workflow.ID, true)
	if err != nil || len(triggers) != 1 || triggers[0].ID != "manual" || triggers[0].Revision != 1 {
		t.Fatalf("ListWorkflowTriggers() = %#v error=%v", triggers, err)
	}
	if existing, created, err := store.PublishWorkflow(ctx, workflow.ID, draft.Version, workflows.WorkflowRevision{}, triggers); err != nil || created || existing.Revision != 1 {
		t.Fatalf("idempotent PublishWorkflow() = %#v created=%v error=%v", existing, created, err)
	}

	secondDraft, err := store.SaveWorkflowDraft(ctx, workflows.WorkflowDraft{
		WorkflowID: workflow.ID,
		SpecHash:   "hash-2",
		SpecJSON:   `{"nodes":[{"id":"start"}],"edges":[],"triggers":[],"settings":{}}`,
	}, draft.Version)
	if err != nil {
		t.Fatalf("second SaveWorkflowDraft() error = %v", err)
	}
	if _, _, err := store.PublishWorkflow(ctx, workflow.ID, secondDraft.Version, workflows.WorkflowRevision{}, []workflows.WorkflowTrigger{{
		ID: "invalid", NodeID: "start", Kind: workflows.TriggerKindManual, Enabled: true, ConfigJSON: `{not-json}`,
	}}); err == nil {
		t.Fatalf("PublishWorkflow() with invalid trigger returned nil error")
	}
	if afterRollback, err := store.GetWorkflow(ctx, workflow.ID); err != nil || afterRollback.CurrentRevision != 1 || afterRollback.SpecHash != "hash-1" {
		t.Fatalf("workflow after rolled-back publish = %#v error=%v", afterRollback, err)
	}
	if _, err := store.GetWorkflowRevision(ctx, workflow.ID, 2); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("rolled-back workflow revision error = %v, want not found", err)
	}
	second, created, err := store.PublishWorkflow(ctx, workflow.ID, secondDraft.Version, workflows.WorkflowRevision{}, []workflows.WorkflowTrigger{{
		ID: "manual-v2", NodeID: "start", Kind: workflows.TriggerKindManual, Enabled: true, ConfigJSON: `{}`,
	}})
	if err != nil || !created || second.Revision != 2 {
		t.Fatalf("second PublishWorkflow() = %#v created=%v error=%v", second, created, err)
	}
	firstAgain, err := store.GetWorkflowRevision(ctx, workflow.ID, 1)
	if err != nil || firstAgain.SpecHash != "hash-1" {
		t.Fatalf("immutable first revision = %#v error=%v", firstAgain, err)
	}
	revisions, err := store.ListWorkflowRevisions(ctx, workflow.ID, 10, 0)
	if err != nil || len(revisions) != 2 || revisions[0].Revision != 2 || revisions[1].Revision != 1 {
		t.Fatalf("ListWorkflowRevisions() = %#v error=%v", revisions, err)
	}
	secondPage, err := store.ListWorkflowRevisions(ctx, workflow.ID, 1, 1)
	if err != nil || len(secondPage) != 1 || secondPage[0].Revision != 1 {
		t.Fatalf("ListWorkflowRevisions(offset) = %#v error=%v", secondPage, err)
	}
}

func TestWorkflowCreateWithDraftIsAtomic(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	if _, _, err := store.CreateWorkflowWithDraft(ctx, workflows.Workflow{ID: "invalid-create", Name: "Invalid", Enabled: true}, workflows.WorkflowDraft{
		SpecHash: "invalid-hash", SpecJSON: `{not-json}`,
	}); err == nil {
		t.Fatalf("CreateWorkflowWithDraft() invalid draft returned nil error")
	}
	if _, err := store.GetWorkflowIncludingRemoved(ctx, "invalid-create"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("invalid CreateWorkflowWithDraft() left workflow behind, error=%v", err)
	}

	workflow, draft, err := store.CreateWorkflowWithDraft(ctx, workflows.Workflow{ID: "atomic-create", Name: "Atomic", Enabled: true}, workflows.WorkflowDraft{
		SpecHash: "atomic-hash", SpecJSON: `{"nodes":[]}`,
	})
	if err != nil {
		t.Fatalf("CreateWorkflowWithDraft() error = %v", err)
	}
	if workflow.DraftVersion != 1 || draft.Version != 1 || draft.WorkflowID != workflow.ID || draft.CreatedAt.IsZero() {
		t.Fatalf("CreateWorkflowWithDraft() workflow=%#v draft=%#v", workflow, draft)
	}
}

func TestWorkflowRunClaimLeaseCompletionAndEventResume(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, revision := createPublishedWorkflowFixture(t, store)
	now := time.Now().UTC().Truncate(time.Millisecond)

	run, created, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID:              "run-1",
		WorkflowID:      workflow.ID,
		Revision:        revision.Revision,
		TriggerID:       "manual",
		TriggerNodeID:   "start",
		ClientRequestID: "request-1",
		InputJSON:       `{"incident_id":"INC-1"}`,
		Status:          workflows.RunStatusQueued,
		CreatedAt:       now,
	}, []workflows.WorkflowNodeRun{
		{NodeID: "analyze", NodeName: "Analyze", NodeType: workflows.NodeTypeAgent, Status: workflows.NodeStatusReady, InputJSON: `{"prompt":"inspect"}`, MaxAttempts: 2},
		{NodeID: "notify", NodeName: "Notify", NodeType: workflows.NodeTypeAction, Status: workflows.NodeStatusBlocked, MaxAttempts: 1},
	})
	if err != nil || !created {
		t.Fatalf("CreateWorkflowRun() = %#v created=%v error=%v", run, created, err)
	}
	duplicate, created, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-ignored", WorkflowID: workflow.ID, Revision: revision.Revision, ClientRequestID: "request-1", InputJSON: `{}`,
	}, nil)
	if err != nil || created || duplicate.ID != run.ID {
		t.Fatalf("idempotent CreateWorkflowRun() = %#v created=%v error=%v", duplicate, created, err)
	}

	node, attempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-a", now, now.Add(time.Minute))
	if err != nil || !claimed || node.NodeID != "analyze" || attempt.Number != 1 || attempt.IdempotencyKey != "run-1/analyze" {
		t.Fatalf("ClaimReadyWorkflowNode() node=%#v attempt=%#v claimed=%v error=%v", node, attempt, claimed, err)
	}
	if _, _, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", now, now.Add(time.Minute)); err != nil || claimed {
		t.Fatalf("competing ClaimReadyWorkflowNode() claimed=%v error=%v", claimed, err)
	}
	if renewed, err := store.RenewWorkflowNodeLease(ctx, run.ID, node.NodeID, attempt.ID, "wrong-owner", now.Add(2*time.Minute)); err != nil || renewed {
		t.Fatalf("wrong owner RenewWorkflowNodeLease() renewed=%v error=%v", renewed, err)
	}
	if renewed, err := store.RenewWorkflowNodeLease(ctx, run.ID, node.NodeID, attempt.ID, "worker-a", now.Add(2*time.Minute)); err != nil || !renewed {
		t.Fatalf("RenewWorkflowNodeLease() renewed=%v error=%v", renewed, err)
	}

	wrongAttempt := attempt
	wrongAttempt.LeaseOwner = "worker-b"
	wrongAttempt.Status = workflows.AttemptStatusSucceeded
	if _, completed, err := store.CompleteWorkflowNodeAttempt(ctx, wrongAttempt, workflows.NodeStatusSucceeded, "", time.Time{}); err != nil || completed {
		t.Fatalf("stale CompleteWorkflowNodeAttempt() completed=%v error=%v", completed, err)
	}
	attempt.Status = workflows.AttemptStatusSucceeded
	attempt.OutputJSON = `{"severity":"high"}`
	attempt.RawOutput = "high"
	attempt.Artifacts = []workflows.WorkflowArtifact{{ID: "artifact-1", Name: "analysis.json", Path: "/tmp/analysis.json"}}
	completedNode, completed, err := store.CompleteWorkflowNodeAttempt(ctx, attempt, workflows.NodeStatusSucceeded, "artifact-1", time.Time{})
	if err != nil || !completed || completedNode.Status != workflows.NodeStatusSucceeded || completedNode.RawOutput != "high" || len(completedNode.Artifacts) != 1 {
		t.Fatalf("CompleteWorkflowNodeAttempt() node=%#v completed=%v error=%v", completedNode, completed, err)
	}
	if _, completed, err := store.CompleteWorkflowNodeAttempt(ctx, attempt, workflows.NodeStatusSucceeded, "artifact-1", time.Time{}); err != nil || completed {
		t.Fatalf("duplicate CompleteWorkflowNodeAttempt() completed=%v error=%v", completed, err)
	}

	if ready, err := store.SetWorkflowNodeReady(ctx, run.ID, "notify", `{"message":"alert"}`, "", now); err != nil || !ready {
		t.Fatalf("SetWorkflowNodeReady() ready=%v error=%v", ready, err)
	}
	notifyNode, notifyAttempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", now, now.Add(time.Minute))
	if err != nil || !claimed || notifyNode.NodeID != "notify" {
		t.Fatalf("claim notify node=%#v attempt=%#v claimed=%v error=%v", notifyNode, notifyAttempt, claimed, err)
	}
	notifyAttempt.Status = workflows.AttemptStatusSucceeded
	notifyAttempt.OutputJSON = `{"sent":true}`
	if _, completed, err := store.CompleteWorkflowNodeAttempt(ctx, notifyAttempt, workflows.NodeStatusSucceeded, "", time.Time{}); err != nil || !completed {
		t.Fatalf("complete notify completed=%v error=%v", completed, err)
	}
	if finished, err := store.FinishWorkflowRun(ctx, run.ID, workflows.RunStatusSucceeded, "", time.Now().UTC()); err != nil || !finished {
		t.Fatalf("FinishWorkflowRun() finished=%v error=%v", finished, err)
	}
	storedRun, err := store.GetWorkflowRun(ctx, run.ID)
	if err != nil || storedRun.Status != workflows.RunStatusSucceeded || storedRun.CompletedNodeCount != 2 || storedRun.FailedNodeCount != 0 {
		t.Fatalf("GetWorkflowRun() = %#v error=%v", storedRun, err)
	}
	attempts, err := store.ListWorkflowNodeAttempts(ctx, run.ID, "analyze")
	if err != nil || len(attempts) != 1 || attempts[0].Status != workflows.AttemptStatusSucceeded || len(attempts[0].Artifacts) != 1 {
		t.Fatalf("ListWorkflowNodeAttempts() = %#v error=%v", attempts, err)
	}
	events, err := store.ListWorkflowRunEvents(ctx, run.ID, 0, 100)
	if err != nil || len(events) < 7 {
		t.Fatalf("ListWorkflowRunEvents() = %#v error=%v", events, err)
	}
	resumed, err := store.ListWorkflowRunEvents(ctx, run.ID, events[2].Sequence, 100)
	if err != nil || len(resumed) != len(events)-3 || resumed[0].Sequence != events[3].Sequence {
		t.Fatalf("resumed events = %#v error=%v", resumed, err)
	}
}

func TestWorkflowRunStorePersistsArtifactReferencesAndRejectsOversizedInlineValues(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, revision := createPublishedWorkflowFixture(t, store)
	run, created, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-artifact-refs", WorkflowID: workflow.ID, Revision: revision.Revision,
		InputJSON: `{"artifact_ref":"/data/run-input.json","truncated":true}`, InputArtifactRef: "/data/run-input.json",
		OutputJSON: `{}`, Status: workflows.RunStatusQueued,
	}, []workflows.WorkflowNodeRun{{
		NodeID: "work", NodeType: workflows.NodeTypeLLM, Status: workflows.NodeStatusReady,
		InputJSON: `{"artifact_ref":"/data/node-input.json","truncated":true}`, InputArtifactRef: "/data/node-input.json",
	}})
	if err != nil || !created || run.InputArtifactRef != "/data/run-input.json" {
		t.Fatalf("CreateWorkflowRun() run=%#v created=%v error=%v", run, created, err)
	}
	storedRun, err := store.GetWorkflowRun(ctx, run.ID)
	if err != nil || storedRun.InputArtifactRef != "/data/run-input.json" {
		t.Fatalf("GetWorkflowRun() run=%#v error=%v", storedRun, err)
	}
	node, attempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker", time.Now().UTC(), time.Now().UTC().Add(time.Minute))
	if err != nil || !claimed || node.InputArtifactRef != "/data/node-input.json" || attempt.InputArtifactRef != node.InputArtifactRef {
		t.Fatalf("ClaimReadyWorkflowNode() node=%#v attempt=%#v claimed=%v error=%v", node, attempt, claimed, err)
	}
	attempt.Status = workflows.AttemptStatusSucceeded
	attempt.OutputJSON = `{"artifact_ref":"/data/output.json","truncated":true}`
	attempt.ArtifactRef = "/data/output.json"
	if _, completed, err := store.CompleteWorkflowNodeAttempt(ctx, attempt, workflows.NodeStatusSucceeded, attempt.ArtifactRef, time.Time{}); err != nil || !completed {
		t.Fatalf("CompleteWorkflowNodeAttempt() completed=%v error=%v", completed, err)
	}
	attempts, err := store.ListWorkflowNodeAttempts(ctx, run.ID, node.NodeID)
	if err != nil || len(attempts) != 1 || attempts[0].ArtifactRef != "/data/output.json" {
		t.Fatalf("ListWorkflowNodeAttempts() attempts=%#v error=%v", attempts, err)
	}
	if _, err := store.UpdateWorkflowRunOutput(ctx, run.ID, `{"artifact_ref":"/data/run-output.json","truncated":true}`, "/data/run-output.json"); err != nil {
		t.Fatalf("UpdateWorkflowRunOutput() error = %v", err)
	}
	storedRun, err = store.GetWorkflowRun(ctx, run.ID)
	if err != nil || storedRun.OutputArtifactRef != "/data/run-output.json" {
		t.Fatalf("GetWorkflowRun(output ref) run=%#v error=%v", storedRun, err)
	}

	oversized := `{"value":"` + strings.Repeat("x", workflows.MaxInlineWorkflowJSONBytes) + `"}`
	if _, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-too-large", WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: oversized,
	}, nil); err == nil || !strings.Contains(err.Error(), "SQLite inline limit") {
		t.Fatalf("CreateWorkflowRun(oversized input) error = %v", err)
	}
	if _, err := store.SetWorkflowNodeReady(ctx, run.ID, "work", oversized, "/data/input.json", time.Now().UTC()); err == nil || !strings.Contains(err.Error(), "SQLite inline limit") {
		t.Fatalf("SetWorkflowNodeReady(oversized input) error = %v", err)
	}
}

func TestWorkflowAuxiliaryPersistenceAndCursorCAS(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	if sequence, err := store.LatestWorkflowSourceEventSequence(ctx); err != nil || sequence != 0 {
		t.Fatalf("initial LatestWorkflowSourceEventSequence() sequence=%d error=%v", sequence, err)
	}
	sourceEvent, err := store.CreateEvent(ctx, domain.TopicEventRecord{
		ID: "workflow-source-event", Topic: "workflow.test", Source: domain.TopicEventSourceWebhook,
		CorrelationID: "workflow-correlation", PayloadJSON: `{"ok":true}`, DispatchStatus: domain.TopicEventDispatchPending,
	})
	if err != nil {
		t.Fatalf("CreateEvent() error = %v", err)
	}
	if sequence, err := store.LatestWorkflowSourceEventSequence(ctx); err != nil || sequence != sourceEvent.Sequence {
		t.Fatalf("LatestWorkflowSourceEventSequence() sequence=%d want=%d error=%v", sequence, sourceEvent.Sequence, err)
	}
	workflow, revision := createPublishedWorkflowFixture(t, store)
	run, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-aux", WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: `{}`,
	}, nil)
	if err != nil {
		t.Fatalf("CreateWorkflowRun() error = %v", err)
	}

	binding, err := store.UpsertWorkflowSandboxBinding(ctx, workflows.SandboxBinding{RunID: run.ID, GroupID: "main", SandboxID: "sandbox-1"})
	if err != nil || binding.Ownership != "workflow" {
		t.Fatalf("UpsertWorkflowSandboxBinding() = %#v error=%v", binding, err)
	}
	bindings, err := store.ListWorkflowSandboxBindings(ctx, run.ID)
	if err != nil || len(bindings) != 1 || bindings[0].SandboxID != "sandbox-1" {
		t.Fatalf("ListWorkflowSandboxBindings() = %#v error=%v", bindings, err)
	}

	delivery, err := store.UpsertWorkflowEventDelivery(ctx, workflows.EventDelivery{
		EventID: "event-1", WorkflowID: workflow.ID, Revision: revision.Revision, TriggerNodeID: "start", RunID: run.ID,
		Status: workflows.EventDeliveryStatusDelivered,
	})
	if err != nil || delivery.RunID != run.ID {
		t.Fatalf("UpsertWorkflowEventDelivery() = %#v error=%v", delivery, err)
	}
	if _, err := store.UpsertWorkflowEventDelivery(ctx, workflows.EventDelivery{
		EventID: "event-1", WorkflowID: workflow.ID, Revision: revision.Revision, TriggerNodeID: "start",
		Status: workflows.EventDeliveryStatusFailed, Error: "late update",
	}); err != nil {
		t.Fatalf("idempotent UpsertWorkflowEventDelivery() error = %v", err)
	}
	deliveries, err := store.ListWorkflowEventDeliveries(ctx, "event-1")
	if err != nil || len(deliveries) != 1 || deliveries[0].Status != workflows.EventDeliveryStatusFailed || deliveries[0].RunID != run.ID {
		t.Fatalf("ListWorkflowEventDeliveries() = %#v error=%v", deliveries, err)
	}

	cursor, created, err := store.InitializeWorkflowEventCursor(ctx, workflows.EventCursor{Name: "workflow-events", LastSequence: 10})
	if err != nil || !created || cursor.LastSequence != 10 {
		t.Fatalf("InitializeWorkflowEventCursor() = %#v created=%v error=%v", cursor, created, err)
	}
	if existing, created, err := store.InitializeWorkflowEventCursor(ctx, workflows.EventCursor{Name: "workflow-events", LastSequence: 99}); err != nil || created || existing.LastSequence != 10 {
		t.Fatalf("idempotent InitializeWorkflowEventCursor() = %#v created=%v error=%v", existing, created, err)
	}
	if advanced, err := store.AdvanceWorkflowEventCursor(ctx, cursor.Name, 9, 11); err != nil || advanced {
		t.Fatalf("stale AdvanceWorkflowEventCursor() advanced=%v error=%v", advanced, err)
	}
	if advanced, err := store.AdvanceWorkflowEventCursor(ctx, cursor.Name, 10, 12); err != nil || !advanced {
		t.Fatalf("AdvanceWorkflowEventCursor() advanced=%v error=%v", advanced, err)
	}
	storedCursor, found, err := store.GetWorkflowEventCursor(ctx, cursor.Name)
	if err != nil || !found || storedCursor.LastSequence != 12 {
		t.Fatalf("GetWorkflowEventCursor() = %#v found=%v error=%v", storedCursor, found, err)
	}
}

func TestWorkflowDraftAndCursorCASConcurrency(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, err := store.CreateWorkflow(ctx, workflows.Workflow{ID: "workflow-cas", Name: "CAS", Enabled: true})
	if err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}

	start := make(chan struct{})
	results := make(chan error, 2)
	for _, hash := range []string{"hash-a", "hash-b"} {
		hash := hash
		go func() {
			<-start
			_, saveErr := store.SaveWorkflowDraft(ctx, workflows.WorkflowDraft{WorkflowID: workflow.ID, SpecHash: hash, SpecJSON: `{}`}, 0)
			results <- saveErr
		}()
	}
	close(start)
	successes, conflicts := 0, 0
	for range 2 {
		if saveErr := <-results; saveErr == nil {
			successes++
		} else if errors.Is(saveErr, domain.ErrConflict) {
			conflicts++
		} else {
			t.Fatalf("concurrent SaveWorkflowDraft() unexpected error = %v", saveErr)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent SaveWorkflowDraft() successes=%d conflicts=%d", successes, conflicts)
	}
	storedDraft, err := store.GetWorkflowDraft(ctx, workflow.ID)
	if err != nil || storedDraft.Version != 1 {
		t.Fatalf("GetWorkflowDraft() after CAS = %#v error=%v", storedDraft, err)
	}

	cursor, _, err := store.InitializeWorkflowEventCursor(ctx, workflows.EventCursor{Name: "cursor-cas", LastSequence: 5})
	if err != nil {
		t.Fatalf("InitializeWorkflowEventCursor() error = %v", err)
	}
	cursorResults := make(chan bool, 2)
	start = make(chan struct{})
	for _, next := range []int64{6, 7} {
		next := next
		go func() {
			<-start
			advanced, advanceErr := store.AdvanceWorkflowEventCursor(ctx, cursor.Name, 5, next)
			if advanceErr != nil {
				results <- advanceErr
				return
			}
			cursorResults <- advanced
		}()
	}
	close(start)
	advancedCount := 0
	for range 2 {
		select {
		case advanceErr := <-results:
			t.Fatalf("concurrent AdvanceWorkflowEventCursor() error = %v", advanceErr)
		case advanced := <-cursorResults:
			if advanced {
				advancedCount++
			}
		}
	}
	if advancedCount != 1 {
		t.Fatalf("concurrent cursor advances = %d, want 1", advancedCount)
	}
}

func TestWorkflowCancellationWinsAgainstNonCanceledTerminalTransition(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, revision := createPublishedWorkflowFixture(t, store)
	run, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-cancel", WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: `{}`,
	}, []workflows.WorkflowNodeRun{{NodeID: "work", NodeType: workflows.NodeTypeAgent, Status: workflows.NodeStatusReady}})
	if err != nil {
		t.Fatalf("CreateWorkflowRun() error = %v", err)
	}
	if started, err := store.MarkWorkflowRunStarted(ctx, run.ID, time.Now().UTC()); err != nil || !started {
		t.Fatalf("MarkWorkflowRunStarted() started=%v error=%v", started, err)
	}
	if canceled, err := store.RequestWorkflowRunCancelWithReason(ctx, run.ID, "operator request", time.Now().UTC()); err != nil || !canceled {
		t.Fatalf("RequestWorkflowRunCancelWithReason() canceled=%v error=%v", canceled, err)
	}
	if finished, err := store.FinishWorkflowRun(ctx, run.ID, workflows.RunStatusSucceeded, "", time.Now().UTC()); err != nil || finished {
		t.Fatalf("FinishWorkflowRun(succeeded) after cancel finished=%v error=%v", finished, err)
	}
	if finished, err := store.FinishWorkflowRun(ctx, run.ID, workflows.RunStatusCanceled, "", time.Now().UTC()); err != nil || !finished {
		t.Fatalf("FinishWorkflowRun(canceled) finished=%v error=%v", finished, err)
	}
	stored, err := store.GetWorkflowRun(ctx, run.ID)
	if err != nil || stored.Status != workflows.RunStatusCanceled || stored.CancelReason != "operator request" {
		t.Fatalf("canceled workflow run = %#v error=%v", stored, err)
	}

	winningRun, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-finish-first", WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: `{}`,
	}, nil)
	if err != nil {
		t.Fatalf("CreateWorkflowRun(finish first) error = %v", err)
	}
	if finished, err := store.FinishWorkflowRun(ctx, winningRun.ID, workflows.RunStatusSucceeded, "", time.Now().UTC()); err != nil || !finished {
		t.Fatalf("FinishWorkflowRun(finish first) finished=%v error=%v", finished, err)
	}
	if canceled, err := store.RequestWorkflowRunCancel(ctx, winningRun.ID, time.Now().UTC()); err != nil || canceled {
		t.Fatalf("late RequestWorkflowRunCancel() canceled=%v error=%v", canceled, err)
	}
}

func TestWorkflowRetryWaitBecomesClaimableAtReadyTime(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, revision := createPublishedWorkflowFixture(t, store)
	now := time.Now().UTC().Truncate(time.Millisecond)
	run, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-retry", WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: `{}`, CreatedAt: now,
	}, []workflows.WorkflowNodeRun{{NodeID: "retry-node", NodeType: workflows.NodeTypeLLM, Status: workflows.NodeStatusReady, MaxAttempts: 2}})
	if err != nil {
		t.Fatalf("CreateWorkflowRun() error = %v", err)
	}
	_, attempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-a", now, now.Add(time.Minute))
	if err != nil || !claimed {
		t.Fatalf("first claim attempt=%#v claimed=%v error=%v", attempt, claimed, err)
	}
	attempt.Status = workflows.AttemptStatusFailed
	attempt.Error = "transient"
	retryAt := now.Add(10 * time.Second)
	if node, completed, err := store.CompleteWorkflowNodeAttempt(ctx, attempt, workflows.NodeStatusRetryWait, "", retryAt); err != nil || !completed || node.Status != workflows.NodeStatusRetryWait {
		t.Fatalf("schedule retry node=%#v completed=%v error=%v", node, completed, err)
	}
	if _, _, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", now.Add(9*time.Second), now.Add(time.Minute)); err != nil || claimed {
		t.Fatalf("early retry claim claimed=%v error=%v", claimed, err)
	}
	_, secondAttempt, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", retryAt, retryAt.Add(time.Minute))
	if err != nil || !claimed || secondAttempt.RunID != run.ID || secondAttempt.Number != 2 {
		t.Fatalf("due retry attempt=%#v claimed=%v error=%v", secondAttempt, claimed, err)
	}
}

func TestWorkflowClaimEnforcesRunParallelismAndSandboxGroups(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, revision := createPublishedWorkflowFixture(t, store)
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
		ID: "run-limits", WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: `{}`,
		ConcurrencyPolicy: workflows.WorkflowConcurrencyParallel, MaxParallelNodes: 2, CreatedAt: now,
	}, []workflows.WorkflowNodeRun{
		{NodeID: "a", NodeType: workflows.NodeTypeCommand, Status: workflows.NodeStatusReady, SandboxGroup: "shared"},
		{NodeID: "b", NodeType: workflows.NodeTypeCommand, Status: workflows.NodeStatusReady, SandboxGroup: "shared"},
		{NodeID: "c", NodeType: workflows.NodeTypeCommand, Status: workflows.NodeStatusReady, SandboxGroup: "other"},
	})
	if err != nil {
		t.Fatalf("CreateWorkflowRun() error = %v", err)
	}
	_, first, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-a", now, now.Add(time.Minute))
	if err != nil || !claimed || first.NodeID != "a" {
		t.Fatalf("first claim = %#v claimed=%v error=%v", first, claimed, err)
	}
	_, second, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", now, now.Add(time.Minute))
	if err != nil || !claimed || second.NodeID != "c" {
		t.Fatalf("second claim = %#v claimed=%v error=%v", second, claimed, err)
	}
	if _, _, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-c", now, now.Add(time.Minute)); err != nil || claimed {
		t.Fatalf("claim above max parallel claimed=%v error=%v", claimed, err)
	}
	first.Status = workflows.AttemptStatusSucceeded
	first.OutputJSON = `{}`
	if _, completed, err := store.CompleteWorkflowNodeAttempt(ctx, first, workflows.NodeStatusSucceeded, "", time.Time{}); err != nil || !completed {
		t.Fatalf("CompleteWorkflowNodeAttempt() completed=%v error=%v", completed, err)
	}
	_, third, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-c", now.Add(time.Millisecond), now.Add(time.Minute))
	if err != nil || !claimed || third.NodeID != "b" {
		t.Fatalf("third claim = %#v claimed=%v error=%v", third, claimed, err)
	}
}

func TestWorkflowClaimEnforcesSerialWorkflowRuns(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, revision := createPublishedWorkflowFixture(t, store)
	now := time.Now().UTC().Truncate(time.Millisecond)
	for index, runID := range []string{"run-serial-a", "run-serial-b"} {
		_, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
			ID: runID, WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: `{}`,
			ConcurrencyPolicy: workflows.WorkflowConcurrencySerial, CreatedAt: now.Add(time.Duration(index) * time.Millisecond),
		}, []workflows.WorkflowNodeRun{{NodeID: "work", NodeType: workflows.NodeTypeLLM, Status: workflows.NodeStatusReady}})
		if err != nil {
			t.Fatalf("CreateWorkflowRun(%s) error = %v", runID, err)
		}
	}
	_, first, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-a", now.Add(time.Second), now.Add(time.Minute))
	if err != nil || !claimed || first.RunID != "run-serial-a" {
		t.Fatalf("first serial claim = %#v claimed=%v error=%v", first, claimed, err)
	}
	if _, _, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", now.Add(time.Second), now.Add(time.Minute)); err != nil || claimed {
		t.Fatalf("overlapping serial claim claimed=%v error=%v", claimed, err)
	}
	first.Status = workflows.AttemptStatusSucceeded
	first.OutputJSON = `{}`
	if _, completed, err := store.CompleteWorkflowNodeAttempt(ctx, first, workflows.NodeStatusSucceeded, "", time.Time{}); err != nil || !completed {
		t.Fatalf("complete first serial run node completed=%v error=%v", completed, err)
	}
	if finished, err := store.FinishWorkflowRun(ctx, first.RunID, workflows.RunStatusSucceeded, "", now.Add(2*time.Second)); err != nil || !finished {
		t.Fatalf("FinishWorkflowRun() finished=%v error=%v", finished, err)
	}
	_, second, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", now.Add(3*time.Second), now.Add(time.Minute))
	if err != nil || !claimed || second.RunID != "run-serial-b" {
		t.Fatalf("second serial claim = %#v claimed=%v error=%v", second, claimed, err)
	}
}

func TestWorkflowClaimAllowsParallelWorkflowRuns(t *testing.T) {
	ctx := context.Background()
	store := newWorkflowTestStore(t)
	workflow, revision := createPublishedWorkflowFixture(t, store)
	now := time.Now().UTC().Truncate(time.Millisecond)
	for index, runID := range []string{"run-parallel-a", "run-parallel-b"} {
		_, _, err := store.CreateWorkflowRun(ctx, workflows.WorkflowRun{
			ID: runID, WorkflowID: workflow.ID, Revision: revision.Revision, InputJSON: `{}`,
			ConcurrencyPolicy: workflows.WorkflowConcurrencyParallel, MaxParallelNodes: 1,
			CreatedAt: now.Add(time.Duration(index) * time.Millisecond),
		}, []workflows.WorkflowNodeRun{{NodeID: "work", NodeType: workflows.NodeTypeLLM, Status: workflows.NodeStatusReady}})
		if err != nil {
			t.Fatalf("CreateWorkflowRun(%s) error = %v", runID, err)
		}
	}
	_, first, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-a", now.Add(time.Second), now.Add(time.Minute))
	if err != nil || !claimed || first.RunID != "run-parallel-a" {
		t.Fatalf("first parallel claim = %#v claimed=%v error=%v", first, claimed, err)
	}
	_, second, claimed, err := store.ClaimReadyWorkflowNode(ctx, "worker-b", now.Add(time.Second), now.Add(time.Minute))
	if err != nil || !claimed || second.RunID != "run-parallel-b" {
		t.Fatalf("second parallel claim = %#v claimed=%v error=%v", second, claimed, err)
	}
}

func newWorkflowTestStore(t *testing.T) *ConfigStore {
	t.Helper()
	store := FromDB(newMemoryDB(t))
	store.DB().SetMaxOpenConns(1)
	store.DB().SetMaxIdleConns(1)
	if err := store.InitSchema(context.Background()); err != nil {
		t.Fatalf("InitSchema() error = %v", err)
	}
	return store
}

func createPublishedWorkflowFixture(t *testing.T, store *ConfigStore) (workflows.Workflow, workflows.WorkflowRevision) {
	t.Helper()
	ctx := context.Background()
	workflow, err := store.CreateWorkflow(ctx, workflows.Workflow{ID: "workflow-fixture", Name: "Fixture", Enabled: true})
	if err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}
	draft, err := store.SaveWorkflowDraft(ctx, workflows.WorkflowDraft{
		WorkflowID: workflow.ID, SpecHash: "fixture-hash", SpecJSON: `{"nodes":[],"edges":[],"triggers":[],"settings":{}}`,
	}, 0)
	if err != nil {
		t.Fatalf("SaveWorkflowDraft() error = %v", err)
	}
	revision, _, err := store.PublishWorkflow(ctx, workflow.ID, draft.Version, workflows.WorkflowRevision{}, []workflows.WorkflowTrigger{{
		ID: "manual", NodeID: "start", Kind: workflows.TriggerKindManual, Enabled: true, ConfigJSON: `{}`,
	}})
	if err != nil {
		t.Fatalf("PublishWorkflow() error = %v", err)
	}
	return workflow, revision
}
