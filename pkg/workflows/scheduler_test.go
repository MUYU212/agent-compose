package workflows

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	domain "agent-compose/pkg/model"
)

func TestWorkflowSchedulerProcessesScheduledAndEventTriggers(t *testing.T) {
	now := time.Date(2026, time.July, 14, 10, 0, 0, 0, time.UTC)
	spec := NormalizeWorkflowSpec(WorkflowSpec{
		Name: "event target",
		Nodes: []NodeSpec{
			{ID: "event", Type: NodeTypeEvent},
			{ID: "log", Type: NodeTypeLog},
		},
		Edges:    []EdgeSpec{{ID: "event-log", SourceNodeID: "event", TargetNodeID: "log"}},
		Triggers: []WorkflowTriggerSpec{{ID: "event-trigger", NodeID: "event", Kind: TriggerKindEvent, Enabled: true, Config: json.RawMessage(`{"topic":"incident.*"}`)}},
	})
	specJSON, err := EncodeWorkflowSpec(spec)
	if err != nil {
		t.Fatalf("EncodeWorkflowSpec() error = %v", err)
	}
	store := &schedulerStoreFake{
		due: map[TriggerKind][]WorkflowTrigger{
			TriggerKindCron: {{
				WorkflowID: "scheduled-workflow", Revision: 3, ID: "cron-trigger", NodeID: "cron",
				Kind: TriggerKindCron, Enabled: true, ConfigJSON: `{"expression":"*/5 * * * *","timezone":"UTC"}`, NextFireAt: now,
			}},
		},
		enabled: map[TriggerKind][]WorkflowTrigger{
			TriggerKindEvent: {{
				WorkflowID: "event-workflow", Revision: 4, ID: "event-trigger", NodeID: "event",
				Kind: TriggerKindEvent, Enabled: true, ConfigJSON: `{"topic":"incident.*"}`, StartSequence: 10,
			}},
		},
		events: []domain.TopicEventRecord{{
			ID: "event-11", Sequence: 11, Topic: "incident.created", Source: domain.TopicEventSourceSystem,
			CorrelationID: "correlation-1", PayloadJSON: `{"severity":"high"}`, PublisherRunID: "parent-run", EventChainDepth: 2,
		}},
		revisions: map[string]WorkflowRevision{"event-workflow/4": {WorkflowID: "event-workflow", Revision: 4, SpecJSON: specJSON}},
	}
	runs := &schedulerRunStarterFake{}
	scheduler, err := NewWorkflowScheduler(store, runs, SchedulerConfig{BatchSize: 20})
	if err != nil {
		t.Fatalf("NewWorkflowScheduler() error = %v", err)
	}
	scheduler.now = func() time.Time { return now }

	if err := scheduler.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("ProcessOnce() error = %v", err)
	}
	if len(runs.requests) != 2 {
		t.Fatalf("run requests = %#v", runs.requests)
	}
	scheduled := runs.requests[0]
	if scheduled.WorkflowID != "scheduled-workflow" || scheduled.Revision != 3 || scheduled.ClientRequestID != "schedule:cron-trigger:3:1784023200000" {
		t.Fatalf("scheduled request = %#v", scheduled)
	}
	if len(store.marked) != 1 || !store.marked[0].next.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("marked triggers = %#v", store.marked)
	}
	eventRequest := runs.requests[1]
	if eventRequest.ClientRequestID != "event:event-11:event-trigger" || eventRequest.ParentRunID != "parent-run" || eventRequest.EventChainDepth != 2 {
		t.Fatalf("event request = %#v", eventRequest)
	}
	if store.cursor.LastSequence != 11 {
		t.Fatalf("cursor = %#v", store.cursor)
	}
	if len(store.deliveries) != 2 || store.deliveries[len(store.deliveries)-1].Status != EventDeliveryStatusDelivered {
		t.Fatalf("deliveries = %#v", store.deliveries)
	}

	if err := scheduler.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("second ProcessOnce() error = %v", err)
	}
	if len(runs.requests) != 2 {
		t.Fatalf("second ProcessOnce() created requests = %#v", runs.requests)
	}
}

func TestWorkflowSchedulerSkipsExcessiveEventChainAndPreEnableEvents(t *testing.T) {
	specJSON, err := EncodeWorkflowSpec(NormalizeWorkflowSpec(WorkflowSpec{
		Name:     "depth",
		Nodes:    []NodeSpec{{ID: "event", Type: NodeTypeEvent}},
		Triggers: []WorkflowTriggerSpec{{ID: "event-trigger", NodeID: "event", Kind: TriggerKindEvent, Enabled: true, Config: json.RawMessage(`{"topic":"workflow.*"}`)}},
		Settings: WorkflowSettings{MaxEventChainDepth: 3},
	}))
	if err != nil {
		t.Fatalf("EncodeWorkflowSpec() error = %v", err)
	}
	store := &schedulerStoreFake{
		enabled: map[TriggerKind][]WorkflowTrigger{
			TriggerKindEvent: {{
				WorkflowID: "workflow", Revision: 1, ID: "event-trigger", NodeID: "event", Kind: TriggerKindEvent,
				Enabled: true, ConfigJSON: `{"topic":"workflow.*"}`, StartSequence: 20,
			}},
		},
		events: []domain.TopicEventRecord{
			{ID: "old", Sequence: 20, Topic: "workflow.done", Source: domain.TopicEventSourceSystem, PayloadJSON: `{}`},
			{ID: "deep", Sequence: 21, Topic: "workflow.done", Source: domain.TopicEventSourceSystem, PayloadJSON: `{}`, EventChainDepth: 4},
		},
		revisions: map[string]WorkflowRevision{"workflow/1": {WorkflowID: "workflow", Revision: 1, SpecJSON: specJSON}},
	}
	runs := &schedulerRunStarterFake{}
	scheduler, err := NewWorkflowScheduler(store, runs, SchedulerConfig{})
	if err != nil {
		t.Fatalf("NewWorkflowScheduler() error = %v", err)
	}
	if err := scheduler.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("ProcessOnce() error = %v", err)
	}
	if len(runs.requests) != 0 {
		t.Fatalf("run requests = %#v", runs.requests)
	}
	if len(store.deliveries) != 1 || store.deliveries[0].Status != EventDeliveryStatusSkipped {
		t.Fatalf("deliveries = %#v", store.deliveries)
	}
	if store.cursor.LastSequence != 21 {
		t.Fatalf("cursor = %#v", store.cursor)
	}
}

type schedulerMarkedTrigger struct {
	workflowID string
	triggerID  string
	last       time.Time
	next       time.Time
}

type schedulerStoreFake struct {
	due        map[TriggerKind][]WorkflowTrigger
	enabled    map[TriggerKind][]WorkflowTrigger
	events     []domain.TopicEventRecord
	revisions  map[string]WorkflowRevision
	cursor     EventCursor
	cursorSet  bool
	marked     []schedulerMarkedTrigger
	deliveries []EventDelivery
}

func (s *schedulerStoreFake) ListDueWorkflowTriggers(_ context.Context, kind TriggerKind, _ time.Time, _ int) ([]WorkflowTrigger, error) {
	items := s.due[kind]
	if s.due != nil {
		s.due[kind] = nil
	}
	return append([]WorkflowTrigger(nil), items...), nil
}

func (s *schedulerStoreFake) ListEnabledWorkflowTriggersByKind(_ context.Context, kind TriggerKind, _ int) ([]WorkflowTrigger, error) {
	return append([]WorkflowTrigger(nil), s.enabled[kind]...), nil
}

func (s *schedulerStoreFake) MarkWorkflowTriggerFired(_ context.Context, workflowID, triggerID string, last, next time.Time) (bool, error) {
	s.marked = append(s.marked, schedulerMarkedTrigger{workflowID: workflowID, triggerID: triggerID, last: last, next: next})
	return true, nil
}

func (s *schedulerStoreFake) GetWorkflowRevision(_ context.Context, workflowID string, revision int64) (WorkflowRevision, error) {
	item, ok := s.revisions[fmt.Sprintf("%s/%d", workflowID, revision)]
	if !ok {
		return WorkflowRevision{}, fmt.Errorf("revision not found")
	}
	return item, nil
}

func (s *schedulerStoreFake) ListWorkflowSourceEvents(_ context.Context, after int64, limit int) ([]domain.TopicEventRecord, error) {
	items := make([]domain.TopicEventRecord, 0, limit)
	for _, event := range s.events {
		if event.Sequence > after {
			items = append(items, event)
		}
		if len(items) == limit {
			break
		}
	}
	return items, nil
}

func (s *schedulerStoreFake) GetWorkflowEventCursor(_ context.Context, _ string) (EventCursor, bool, error) {
	return s.cursor, s.cursorSet, nil
}

func (s *schedulerStoreFake) InitializeWorkflowEventCursor(_ context.Context, cursor EventCursor) (EventCursor, bool, error) {
	if !s.cursorSet {
		s.cursor = cursor
		s.cursorSet = true
		return cursor, true, nil
	}
	return s.cursor, false, nil
}

func (s *schedulerStoreFake) AdvanceWorkflowEventCursor(_ context.Context, name string, expected, next int64) (bool, error) {
	if !s.cursorSet || s.cursor.LastSequence != expected {
		return false, nil
	}
	s.cursor.Name = name
	s.cursor.LastSequence = next
	return true, nil
}

func (s *schedulerStoreFake) UpsertWorkflowEventDelivery(_ context.Context, delivery EventDelivery) (EventDelivery, error) {
	s.deliveries = append(s.deliveries, delivery)
	return delivery, nil
}

type schedulerRunStarterFake struct {
	requests []StartRunRequest
}

func (s *schedulerRunStarterFake) StartWorkflowRun(_ context.Context, request StartRunRequest) (StartRunResult, error) {
	s.requests = append(s.requests, request)
	runID := fmt.Sprintf("run-%d", len(s.requests))
	return StartRunResult{Run: WorkflowRun{ID: runID, WorkflowID: request.WorkflowID, Revision: request.Revision}, Started: true}, nil
}
