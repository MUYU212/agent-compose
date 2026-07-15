package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	domain "agent-compose/pkg/model"
)

const defaultWorkflowEventCursor = "workflow-trigger-events-v1"

type WorkflowRunStarter interface {
	StartWorkflowRun(context.Context, StartRunRequest) (StartRunResult, error)
}

type SchedulerStore interface {
	ListDueWorkflowTriggers(context.Context, TriggerKind, time.Time, int) ([]WorkflowTrigger, error)
	ListEnabledWorkflowTriggersByKind(context.Context, TriggerKind, int) ([]WorkflowTrigger, error)
	MarkWorkflowTriggerFired(context.Context, string, string, time.Time, time.Time) (bool, error)
	GetWorkflowRevision(context.Context, string, int64) (WorkflowRevision, error)
	ListWorkflowSourceEvents(context.Context, int64, int) ([]domain.TopicEventRecord, error)
	GetWorkflowEventCursor(context.Context, string) (EventCursor, bool, error)
	InitializeWorkflowEventCursor(context.Context, EventCursor) (EventCursor, bool, error)
	AdvanceWorkflowEventCursor(context.Context, string, int64, int64) (bool, error)
	UpsertWorkflowEventDelivery(context.Context, EventDelivery) (EventDelivery, error)
}

type SchedulerConfig struct {
	PollInterval time.Duration
	BatchSize    int
	CursorName   string
}

type WorkflowScheduler struct {
	store        SchedulerStore
	runs         WorkflowRunStarter
	pollInterval time.Duration
	batchSize    int
	cursorName   string
	now          func() time.Time
}

func NewWorkflowScheduler(store SchedulerStore, runs WorkflowRunStarter, config SchedulerConfig) (*WorkflowScheduler, error) {
	if store == nil || runs == nil {
		return nil, fmt.Errorf("workflow scheduler store and run starter are required")
	}
	if config.PollInterval <= 0 {
		config.PollInterval = time.Second
	}
	if config.BatchSize <= 0 || config.BatchSize > 500 {
		config.BatchSize = 100
	}
	if config.CursorName = strings.TrimSpace(config.CursorName); config.CursorName == "" {
		config.CursorName = defaultWorkflowEventCursor
	}
	return &WorkflowScheduler{
		store: store, runs: runs, pollInterval: config.PollInterval,
		batchSize: config.BatchSize, cursorName: config.CursorName,
		now: func() time.Time { return time.Now().UTC() },
	}, nil
}

// Run blocks until ctx is canceled. Individual trigger failures are logged and
// retried on the next poll; they do not terminate the daemon background loop.
func (s *WorkflowScheduler) Run(ctx context.Context) error {
	if s == nil {
		return fmt.Errorf("workflow scheduler is unavailable")
	}
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()
	for {
		if err := s.ProcessOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("workflow scheduler iteration failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *WorkflowScheduler) ProcessOnce(ctx context.Context) error {
	if s == nil || s.store == nil || s.runs == nil {
		return fmt.Errorf("workflow scheduler is unavailable")
	}
	now := s.now().UTC()
	var iterationErrors []error
	for _, kind := range []TriggerKind{TriggerKindCron, TriggerKindInterval} {
		if err := s.processScheduledTriggers(ctx, kind, now); err != nil {
			iterationErrors = append(iterationErrors, err)
		}
	}
	if err := s.processSourceEvents(ctx); err != nil {
		iterationErrors = append(iterationErrors, err)
	}
	return errors.Join(iterationErrors...)
}

func (s *WorkflowScheduler) processScheduledTriggers(ctx context.Context, kind TriggerKind, now time.Time) error {
	triggers, err := s.store.ListDueWorkflowTriggers(ctx, kind, now, s.batchSize)
	if err != nil {
		return err
	}
	for _, trigger := range triggers {
		fireAt := trigger.NextFireAt.UTC()
		clientRequestID := fmt.Sprintf("schedule:%s:%d:%d", trigger.ID, trigger.Revision, fireAt.UnixMilli())
		_, err := s.runs.StartWorkflowRun(ctx, StartRunRequest{
			WorkflowID: trigger.WorkflowID, Revision: trigger.Revision, TriggerNodeID: trigger.NodeID,
			ClientRequestID: clientRequestID,
			Input: map[string]any{
				"kind":         string(trigger.Kind),
				"trigger_id":   trigger.ID,
				"scheduled_at": fireAt.Format(time.RFC3339Nano),
			},
		})
		if err != nil {
			return fmt.Errorf("start scheduled workflow %s trigger %s: %w", trigger.WorkflowID, trigger.ID, err)
		}
		base := now
		if fireAt.After(base) {
			base = fireAt
		}
		nextFireAt, err := NextWorkflowTriggerFire(base, trigger.Kind, json.RawMessage(trigger.ConfigJSON))
		if err != nil {
			return fmt.Errorf("compute next workflow trigger %s: %w", trigger.ID, err)
		}
		_, err = s.store.MarkWorkflowTriggerFired(ctx, trigger.WorkflowID, trigger.ID, fireAt, nextFireAt)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *WorkflowScheduler) processSourceEvents(ctx context.Context) error {
	cursor, found, err := s.store.GetWorkflowEventCursor(ctx, s.cursorName)
	if err != nil {
		return err
	}
	if !found {
		cursor, _, err = s.store.InitializeWorkflowEventCursor(ctx, EventCursor{Name: s.cursorName, LastSequence: 0})
		if err != nil {
			return err
		}
	}
	events, err := s.store.ListWorkflowSourceEvents(ctx, cursor.LastSequence, s.batchSize)
	if err != nil {
		return err
	}
	eventTriggers, err := s.store.ListEnabledWorkflowTriggersByKind(ctx, TriggerKindEvent, 5000)
	if err != nil {
		return err
	}
	webhookTriggers, err := s.store.ListEnabledWorkflowTriggersByKind(ctx, TriggerKindWebhook, 5000)
	if err != nil {
		return err
	}
	triggers := append(eventTriggers, webhookTriggers...)
	expectedSequence := cursor.LastSequence
	for _, event := range events {
		for _, trigger := range triggers {
			if event.Sequence <= trigger.StartSequence || !workflowTriggerMatchesEvent(trigger, event) {
				continue
			}
			if err := s.materializeEventRun(ctx, trigger, event); err != nil {
				return err
			}
		}
		advanced, err := s.store.AdvanceWorkflowEventCursor(ctx, s.cursorName, expectedSequence, event.Sequence)
		if err != nil {
			return err
		}
		if !advanced {
			return fmt.Errorf("workflow event cursor changed concurrently at sequence %d", expectedSequence)
		}
		expectedSequence = event.Sequence
	}
	return nil
}

func (s *WorkflowScheduler) materializeEventRun(ctx context.Context, trigger WorkflowTrigger, event domain.TopicEventRecord) error {
	revision, err := s.store.GetWorkflowRevision(ctx, trigger.WorkflowID, trigger.Revision)
	if err != nil {
		return err
	}
	spec, err := DecodeWorkflowSpec(revision.SpecJSON)
	if err != nil {
		return err
	}
	delivery := EventDelivery{
		EventID: event.ID, WorkflowID: trigger.WorkflowID, Revision: trigger.Revision,
		TriggerNodeID: trigger.NodeID, Status: EventDeliveryStatusProcessing,
	}
	if event.EventChainDepth > spec.Settings.MaxEventChainDepth {
		delivery.Status = EventDeliveryStatusSkipped
		delivery.Error = fmt.Sprintf("event chain depth %d exceeds workflow limit %d", event.EventChainDepth, spec.Settings.MaxEventChainDepth)
		_, err = s.store.UpsertWorkflowEventDelivery(ctx, delivery)
		return err
	}
	if _, err := s.store.UpsertWorkflowEventDelivery(ctx, delivery); err != nil {
		return err
	}
	var payload any
	if err := json.Unmarshal([]byte(event.PayloadJSON), &payload); err != nil {
		delivery.Status = EventDeliveryStatusFailed
		delivery.Error = err.Error()
		_, _ = s.store.UpsertWorkflowEventDelivery(ctx, delivery)
		return fmt.Errorf("decode workflow source event %s: %w", event.ID, err)
	}
	clientRequestID := fmt.Sprintf("event:%s:%s", event.ID, trigger.ID)
	result, err := s.runs.StartWorkflowRun(ctx, StartRunRequest{
		WorkflowID: trigger.WorkflowID, Revision: trigger.Revision, TriggerNodeID: trigger.NodeID,
		ClientRequestID: clientRequestID, CorrelationID: event.CorrelationID,
		ParentEventID: event.ID, ParentRunID: event.PublisherRunID, EventChainDepth: event.EventChainDepth,
		Input: map[string]any{
			"event_id": event.ID,
			"sequence": event.Sequence,
			"topic":    event.Topic,
			"source":   event.Source,
			"payload":  payload,
		},
	})
	if err != nil {
		delivery.Status = EventDeliveryStatusFailed
		delivery.Error = err.Error()
		_, _ = s.store.UpsertWorkflowEventDelivery(ctx, delivery)
		return fmt.Errorf("start event workflow %s trigger %s: %w", trigger.WorkflowID, trigger.ID, err)
	}
	delivery.RunID = result.Run.ID
	delivery.Status = EventDeliveryStatusDelivered
	delivery.Error = ""
	_, err = s.store.UpsertWorkflowEventDelivery(ctx, delivery)
	return err
}

func workflowTriggerMatchesEvent(trigger WorkflowTrigger, event domain.TopicEventRecord) bool {
	var config map[string]any
	if json.Unmarshal([]byte(trigger.ConfigJSON), &config) != nil {
		return false
	}
	switch trigger.Kind {
	case TriggerKindEvent:
		return domain.LoaderTriggerTopicMatches(configString(config, "topic"), event.Topic)
	case TriggerKindWebhook:
		if event.Source != domain.TopicEventSourceWebhook {
			return false
		}
		path := strings.Trim(configString(config, "path"), "/")
		if path == "" {
			return true
		}
		topicPath := strings.ReplaceAll(path, "/", ".")
		return event.Intent == path || event.Topic == topicPath || strings.HasSuffix(event.Topic, "."+topicPath)
	default:
		return false
	}
}
