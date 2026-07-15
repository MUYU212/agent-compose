package configstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/storage/storeutil"
	"agent-compose/pkg/workflows"
)

func (s *workflowStore) UpsertWorkflowSandboxBinding(ctx context.Context, binding workflows.SandboxBinding) (workflows.SandboxBinding, error) {
	binding.RunID = strings.TrimSpace(binding.RunID)
	binding.GroupID = strings.TrimSpace(binding.GroupID)
	binding.SandboxID = strings.TrimSpace(binding.SandboxID)
	binding.Ownership = strings.TrimSpace(binding.Ownership)
	if binding.RunID == "" || binding.GroupID == "" || binding.SandboxID == "" {
		return workflows.SandboxBinding{}, fmt.Errorf("workflow sandbox binding requires run, group, and sandbox ids")
	}
	if binding.Ownership == "" {
		binding.Ownership = "workflow"
	}
	now := time.Now().UTC()
	if binding.CreatedAt.IsZero() {
		binding.CreatedAt = now
	}
	if binding.UpdatedAt.IsZero() {
		binding.UpdatedAt = now
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO workflow_sandbox_binding(run_id, group_id, sandbox_id, ownership, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(run_id, group_id) DO UPDATE SET sandbox_id = excluded.sandbox_id, ownership = excluded.ownership, updated_at = excluded.updated_at`,
		binding.RunID, binding.GroupID, binding.SandboxID, binding.Ownership, binding.CreatedAt.UnixMilli(), binding.UpdatedAt.UnixMilli())
	if err != nil {
		return workflows.SandboxBinding{}, fmt.Errorf("upsert workflow sandbox binding: %w", err)
	}
	return s.GetWorkflowSandboxBinding(ctx, binding.RunID, binding.GroupID)
}

func (s *workflowStore) GetWorkflowSandboxBinding(ctx context.Context, runID, groupID string) (workflows.SandboxBinding, error) {
	var item workflows.SandboxBinding
	var createdAt, updatedAt int64
	err := s.db.QueryRowContext(ctx, `SELECT run_id, group_id, sandbox_id, ownership, created_at, updated_at
		FROM workflow_sandbox_binding WHERE run_id = ? AND group_id = ?`, strings.TrimSpace(runID), strings.TrimSpace(groupID)).
		Scan(&item.RunID, &item.GroupID, &item.SandboxID, &item.Ownership, &createdAt, &updatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			id := strings.TrimSpace(runID) + "/" + strings.TrimSpace(groupID)
			return workflows.SandboxBinding{}, domain.ResourceError(domain.ErrNotFound, "workflow sandbox binding", id, "workflow sandbox binding not found", err)
		}
		return workflows.SandboxBinding{}, fmt.Errorf("get workflow sandbox binding: %w", err)
	}
	item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	return item, nil
}

func (s *workflowStore) ListWorkflowSandboxBindings(ctx context.Context, runID string) ([]workflows.SandboxBinding, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT run_id, group_id, sandbox_id, ownership, created_at, updated_at
		FROM workflow_sandbox_binding WHERE run_id = ? ORDER BY group_id ASC`, strings.TrimSpace(runID))
	if err != nil {
		return nil, fmt.Errorf("query workflow sandbox bindings: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]workflows.SandboxBinding, 0)
	for rows.Next() {
		var item workflows.SandboxBinding
		var createdAt, updatedAt int64
		if err := rows.Scan(&item.RunID, &item.GroupID, &item.SandboxID, &item.Ownership, &createdAt, &updatedAt); err != nil {
			return nil, fmt.Errorf("scan workflow sandbox binding: %w", err)
		}
		item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
		item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow sandbox bindings: %w", err)
	}
	return items, nil
}

func (s *workflowStore) DeleteWorkflowSandboxBinding(ctx context.Context, runID, groupID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM workflow_sandbox_binding WHERE run_id = ? AND group_id = ?`, strings.TrimSpace(runID), strings.TrimSpace(groupID))
	if err != nil {
		return fmt.Errorf("delete workflow sandbox binding: %w", err)
	}
	return nil
}

func (s *workflowStore) UpsertWorkflowEventDelivery(ctx context.Context, delivery workflows.EventDelivery) (workflows.EventDelivery, error) {
	delivery.EventID = strings.TrimSpace(delivery.EventID)
	delivery.WorkflowID = strings.TrimSpace(delivery.WorkflowID)
	delivery.TriggerNodeID = strings.TrimSpace(delivery.TriggerNodeID)
	delivery.RunID = strings.TrimSpace(delivery.RunID)
	if delivery.EventID == "" || delivery.WorkflowID == "" || delivery.TriggerNodeID == "" || delivery.Revision <= 0 || !delivery.Status.Valid() {
		return workflows.EventDelivery{}, fmt.Errorf("workflow event delivery requires event, workflow, revision, trigger, and valid status")
	}
	now := time.Now().UTC()
	if delivery.CreatedAt.IsZero() {
		delivery.CreatedAt = now
	}
	if delivery.UpdatedAt.IsZero() {
		delivery.UpdatedAt = now
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO workflow_event_delivery(
		event_id, workflow_id, revision, trigger_node_id, run_id, status, error, created_at, updated_at
	) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(event_id, workflow_id, revision, trigger_node_id) DO UPDATE SET
		run_id = CASE WHEN excluded.run_id != '' THEN excluded.run_id ELSE workflow_event_delivery.run_id END,
		status = excluded.status, error = excluded.error, updated_at = excluded.updated_at`, delivery.EventID, delivery.WorkflowID,
		delivery.Revision, delivery.TriggerNodeID, delivery.RunID, string(delivery.Status), strings.TrimSpace(delivery.Error),
		delivery.CreatedAt.UnixMilli(), delivery.UpdatedAt.UnixMilli())
	if err != nil {
		return workflows.EventDelivery{}, fmt.Errorf("upsert workflow event delivery: %w", err)
	}
	return s.GetWorkflowEventDelivery(ctx, delivery.EventID, delivery.WorkflowID, delivery.Revision, delivery.TriggerNodeID)
}

func (s *workflowStore) GetWorkflowEventDelivery(ctx context.Context, eventID, workflowID string, revision int64, triggerNodeID string) (workflows.EventDelivery, error) {
	item, err := scanWorkflowEventDelivery(s.db.QueryRowContext(ctx, `SELECT event_id, workflow_id, revision, trigger_node_id, run_id, status, error, created_at, updated_at
		FROM workflow_event_delivery WHERE event_id = ? AND workflow_id = ? AND revision = ? AND trigger_node_id = ?`,
		strings.TrimSpace(eventID), strings.TrimSpace(workflowID), revision, strings.TrimSpace(triggerNodeID)).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.EventDelivery{}, domain.ResourceError(domain.ErrNotFound, "workflow event delivery", eventID, "workflow event delivery not found", err)
		}
		return workflows.EventDelivery{}, err
	}
	return item, nil
}

func (s *workflowStore) ListWorkflowEventDeliveries(ctx context.Context, eventID string) ([]workflows.EventDelivery, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT event_id, workflow_id, revision, trigger_node_id, run_id, status, error, created_at, updated_at
		FROM workflow_event_delivery WHERE event_id = ? ORDER BY workflow_id ASC, revision ASC, trigger_node_id ASC`, strings.TrimSpace(eventID))
	if err != nil {
		return nil, fmt.Errorf("query workflow event deliveries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]workflows.EventDelivery, 0)
	for rows.Next() {
		item, err := scanWorkflowEventDelivery(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow event deliveries: %w", err)
	}
	return items, nil
}

func (s *workflowStore) GetWorkflowEventCursor(ctx context.Context, name string) (workflows.EventCursor, bool, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return workflows.EventCursor{}, false, fmt.Errorf("workflow event cursor name is required")
	}
	var item workflows.EventCursor
	var updatedAt int64
	err := s.db.QueryRowContext(ctx, `SELECT name, last_sequence, updated_at FROM workflow_event_cursor WHERE name = ?`, name).
		Scan(&item.Name, &item.LastSequence, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return workflows.EventCursor{}, false, nil
	}
	if err != nil {
		return workflows.EventCursor{}, false, fmt.Errorf("get workflow event cursor: %w", err)
	}
	item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	return item, true, nil
}

func (s *workflowStore) InitializeWorkflowEventCursor(ctx context.Context, cursor workflows.EventCursor) (workflows.EventCursor, bool, error) {
	cursor.Name = strings.TrimSpace(cursor.Name)
	if cursor.Name == "" || cursor.LastSequence < 0 {
		return workflows.EventCursor{}, false, fmt.Errorf("valid workflow event cursor is required")
	}
	if cursor.UpdatedAt.IsZero() {
		cursor.UpdatedAt = time.Now().UTC()
	}
	result, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO workflow_event_cursor(name, last_sequence, updated_at) VALUES(?, ?, ?)`,
		cursor.Name, cursor.LastSequence, cursor.UpdatedAt.UnixMilli())
	if err != nil {
		return workflows.EventCursor{}, false, fmt.Errorf("initialize workflow event cursor: %w", err)
	}
	affected, _ := result.RowsAffected()
	stored, _, err := s.GetWorkflowEventCursor(ctx, cursor.Name)
	return stored, affected == 1, err
}

// AdvanceWorkflowEventCursor is monotonic and optimistic. It returns false
// when another scanner advanced the cursor first.
func (s *workflowStore) AdvanceWorkflowEventCursor(ctx context.Context, name string, expectedSequence, nextSequence int64) (bool, error) {
	name = strings.TrimSpace(name)
	if name == "" || expectedSequence < 0 || nextSequence < expectedSequence {
		return false, fmt.Errorf("valid monotonic workflow event cursor advance is required")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE workflow_event_cursor SET last_sequence = ?, updated_at = ?
		WHERE name = ? AND last_sequence = ?`, nextSequence, time.Now().UTC().UnixMilli(), name, expectedSequence)
	if err != nil {
		return false, fmt.Errorf("advance workflow event cursor: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read workflow cursor update count: %w", err)
	}
	return affected == 1, nil
}

// ListWorkflowSourceEvents reads the global durable event log without
// competing for the Loader in-memory bus.
func (s *workflowStore) ListWorkflowSourceEvents(ctx context.Context, afterSequence int64, limit int) ([]domain.TopicEventRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, selectTopicEventSQL()+` WHERE sequence > ? ORDER BY sequence ASC LIMIT ?`, afterSequence, limit)
	if err != nil {
		return nil, fmt.Errorf("query workflow source events: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanTopicEvents(rows)
}

// LatestWorkflowSourceEventSequence returns the durable event-log high-water
// mark used when publishing a new event trigger. Starting after this sequence
// prevents the trigger from replaying events that predate its publication.
func (s *workflowStore) LatestWorkflowSourceEventSequence(ctx context.Context) (int64, error) {
	var sequence int64
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(sequence), 0) FROM event`).Scan(&sequence); err != nil {
		return 0, fmt.Errorf("query latest workflow source event sequence: %w", err)
	}
	return sequence, nil
}

func scanWorkflowEventDelivery(scan func(...any) error) (workflows.EventDelivery, error) {
	var item workflows.EventDelivery
	var status string
	var createdAt, updatedAt int64
	if err := scan(&item.EventID, &item.WorkflowID, &item.Revision, &item.TriggerNodeID, &item.RunID, &status,
		&item.Error, &createdAt, &updatedAt); err != nil {
		return workflows.EventDelivery{}, fmt.Errorf("scan workflow event delivery: %w", err)
	}
	item.Status = workflows.EventDeliveryStatus(status)
	item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	return item, nil
}
