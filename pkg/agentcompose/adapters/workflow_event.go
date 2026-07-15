package adapters

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workflows"
)

const maxWorkflowPublishedEventChainDepth = 128

type WorkflowEventStore interface {
	CreateEvent(context.Context, domain.TopicEventRecord) (domain.TopicEventRecord, error)
	FindEventByIdempotencyKey(context.Context, string, string) (domain.TopicEventRecord, bool, error)
	UpdateEventPayload(context.Context, string, string) error
}

type WorkflowEventPublisher struct {
	Store WorkflowEventStore
}

func NewWorkflowEventPublisher(store WorkflowEventStore) *WorkflowEventPublisher {
	return &WorkflowEventPublisher{Store: store}
}

func (p *WorkflowEventPublisher) PublishWorkflowEvent(ctx context.Context, request workflows.EventPublishRequest) (any, error) {
	if p == nil || p.Store == nil {
		return nil, fmt.Errorf("workflow event store is unavailable")
	}
	request.Topic = strings.TrimSpace(request.Topic)
	request.CorrelationID = strings.TrimSpace(request.CorrelationID)
	request.ParentRunID = strings.TrimSpace(request.ParentRunID)
	request.IdempotencyKey = strings.TrimSpace(request.IdempotencyKey)
	if err := domain.ValidateTopicEventName(request.Topic); err != nil {
		return nil, err
	}
	if request.ChainDepth < 0 || request.ChainDepth > maxWorkflowPublishedEventChainDepth {
		return nil, fmt.Errorf("workflow event chain depth must be between 0 and %d", maxWorkflowPublishedEventChainDepth)
	}

	eventID := workflowPublishedEventID(request.Topic, request.IdempotencyKey)
	correlationID := request.CorrelationID
	parentEventID := ""
	publisherID := ""
	if request.ParentRunID != "" {
		if runs, ok := p.Store.(WorkflowRunReader); ok {
			run, err := runs.GetWorkflowRun(ctx, request.ParentRunID)
			if err != nil {
				return nil, fmt.Errorf("read publishing workflow run: %w", err)
			}
			publisherID = run.WorkflowID
			parentEventID = run.ParentEventID
			if correlationID == "" {
				correlationID = run.CorrelationID
			}
		}
	}
	if correlationID == "" {
		correlationID = eventID
	}
	envelope := workflowPublishedEventEnvelope{
		EventID: eventID, Sequence: 0, Source: "workflow", Topic: request.Topic, CorrelationID: correlationID,
		ParentEventID: parentEventID, ParentRunID: request.ParentRunID, ChainDepth: request.ChainDepth, Body: request.Payload,
	}
	if envelope.Body == nil {
		envelope.Body = map[string]any{}
	}

	if request.IdempotencyKey != "" {
		if existing, ok, err := p.Store.FindEventByIdempotencyKey(ctx, request.Topic, request.IdempotencyKey); err != nil {
			return nil, err
		} else if ok {
			if !workflowPublishedEventEquivalent(existing, envelope) {
				return nil, workflowEventIdempotencyConflict(request.Topic)
			}
			return p.finalizeExistingEvent(ctx, existing, envelope)
		}
	}
	payloadJSON, err := workflowPublishedEventJSON(envelope)
	if err != nil {
		return nil, err
	}
	provider, _ := request.Payload["provider"].(string)
	created, err := p.Store.CreateEvent(ctx, domain.TopicEventRecord{
		ID: eventID, Topic: request.Topic, Source: domain.TopicEventSourceSystem, Provider: strings.TrimSpace(provider),
		Intent: "workflow.publish_event", CorrelationID: correlationID, IdempotencyKey: request.IdempotencyKey,
		PayloadJSON: payloadJSON, DispatchStatus: domain.TopicEventDispatchPending, ParentEventID: parentEventID,
		PublisherType: "workflow", PublisherID: publisherID, PublisherRunID: request.ParentRunID,
		EventChainDepth: request.ChainDepth, CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		if request.IdempotencyKey != "" && errors.Is(err, domain.ErrConflict) {
			existing, ok, lookupErr := p.Store.FindEventByIdempotencyKey(ctx, request.Topic, request.IdempotencyKey)
			if lookupErr != nil {
				return nil, lookupErr
			}
			if ok && workflowPublishedEventEquivalent(existing, envelope) {
				return p.finalizeExistingEvent(ctx, existing, envelope)
			}
		}
		return nil, err
	}
	envelope.Sequence = created.Sequence
	payloadJSON, err = workflowPublishedEventJSON(envelope)
	if err != nil {
		return nil, err
	}
	if err := p.Store.UpdateEventPayload(ctx, created.ID, payloadJSON); err != nil {
		return nil, err
	}
	created.PayloadJSON = payloadJSON
	created.PayloadHash = domain.TopicEventPayloadSHA256(payloadJSON)
	return created, nil
}

func (p *WorkflowEventPublisher) finalizeExistingEvent(ctx context.Context, existing domain.TopicEventRecord, envelope workflowPublishedEventEnvelope) (domain.TopicEventRecord, error) {
	var stored workflowPublishedEventEnvelope
	if err := json.Unmarshal([]byte(existing.PayloadJSON), &stored); err == nil && stored.Sequence == existing.Sequence {
		return existing, nil
	}
	envelope.Sequence = existing.Sequence
	payloadJSON, err := workflowPublishedEventJSON(envelope)
	if err != nil {
		return domain.TopicEventRecord{}, err
	}
	if err := p.Store.UpdateEventPayload(ctx, existing.ID, payloadJSON); err != nil {
		return domain.TopicEventRecord{}, err
	}
	existing.PayloadJSON = payloadJSON
	existing.PayloadHash = domain.TopicEventPayloadSHA256(payloadJSON)
	return existing, nil
}

type workflowPublishedEventEnvelope struct {
	EventID       string         `json:"eventId"`
	Sequence      int64          `json:"sequence"`
	Source        string         `json:"source"`
	Topic         string         `json:"topic"`
	CorrelationID string         `json:"correlationId"`
	ParentEventID string         `json:"parentEventId,omitempty"`
	ParentRunID   string         `json:"parentRunId,omitempty"`
	ChainDepth    int            `json:"chainDepth"`
	Body          map[string]any `json:"body"`
}

func workflowPublishedEventID(topic, idempotencyKey string) string {
	if strings.TrimSpace(idempotencyKey) == "" {
		return "evt_" + uuid.NewString()
	}
	digest := sha256.Sum256([]byte(strings.TrimSpace(topic) + "\x00" + strings.TrimSpace(idempotencyKey)))
	return "evt_workflow_" + hex.EncodeToString(digest[:16])
}

func workflowPublishedEventJSON(envelope workflowPublishedEventEnvelope) (string, error) {
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return "", fmt.Errorf("encode workflow event payload: %w", err)
	}
	return string(encoded), nil
}

func workflowPublishedEventEquivalent(existing domain.TopicEventRecord, desired workflowPublishedEventEnvelope) bool {
	var envelope workflowPublishedEventEnvelope
	if err := json.Unmarshal([]byte(existing.PayloadJSON), &envelope); err != nil {
		return false
	}
	return existing.Topic == desired.Topic && existing.CorrelationID == desired.CorrelationID &&
		existing.ParentEventID == desired.ParentEventID && existing.PublisherRunID == desired.ParentRunID &&
		envelope.EventID == desired.EventID && envelope.Source == desired.Source && envelope.Topic == desired.Topic &&
		envelope.CorrelationID == desired.CorrelationID && envelope.ParentEventID == desired.ParentEventID &&
		envelope.ParentRunID == desired.ParentRunID && envelope.ChainDepth == desired.ChainDepth &&
		workflowEventBodiesEqual(envelope.Body, desired.Body)
}

func workflowEventBodiesEqual(left, right map[string]any) bool {
	leftJSON, leftErr := json.Marshal(left)
	rightJSON, rightErr := json.Marshal(right)
	return leftErr == nil && rightErr == nil && string(leftJSON) == string(rightJSON)
}

func workflowEventIdempotencyConflict(topic string) error {
	return domain.ResourceError(domain.ErrConflict, "workflow event", topic, fmt.Sprintf("workflow event idempotency conflict for topic %q", topic), nil)
}

var _ workflows.EventPublisher = (*WorkflowEventPublisher)(nil)
