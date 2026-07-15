package configstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/storage/storeutil"
	"agent-compose/pkg/workflows"
)

func (s *workflowStore) CreateWorkflow(ctx context.Context, item workflows.Workflow) (workflows.Workflow, error) {
	item, err := normalizeNewWorkflow(item)
	if err != nil {
		return workflows.Workflow{}, err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO workflow(
		id, name, description, enabled, current_revision, draft_version, spec_hash, created_at, updated_at, removed_at
	) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		item.ID, item.Name, item.Description, BoolToInt(item.Enabled), item.CurrentRevision, item.DraftVersion,
		strings.TrimSpace(item.SpecHash), item.CreatedAt.UnixMilli(), item.UpdatedAt.UnixMilli(), unixMilliOrZero(item.RemovedAt),
	)
	if err != nil {
		return workflows.Workflow{}, fmt.Errorf("insert workflow %s: %w", item.ID, err)
	}
	return s.GetWorkflow(ctx, item.ID)
}

// CreateWorkflowWithDraft persists the mutable identity and its initial draft
// in one transaction so a malformed or failed draft write cannot leave an
// empty workflow behind.
func (s *workflowStore) CreateWorkflowWithDraft(ctx context.Context, item workflows.Workflow, draft workflows.WorkflowDraft) (workflows.Workflow, workflows.WorkflowDraft, error) {
	item, err := normalizeNewWorkflow(item)
	if err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, err
	}
	draft.WorkflowID = item.ID
	draft.SpecHash = strings.TrimSpace(draft.SpecHash)
	if draft.SpecHash == "" {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, fmt.Errorf("workflow draft spec hash is required")
	}
	if draft.SpecJSON, err = normalizeWorkflowJSON(draft.SpecJSON, "{}"); err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, fmt.Errorf("invalid workflow draft: %w", err)
	}
	draft.Version = 1
	draft.CreatedAt = item.CreatedAt
	draft.UpdatedAt = item.UpdatedAt
	item.DraftVersion = draft.Version
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, fmt.Errorf("begin create workflow with draft: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow(
		id, name, description, enabled, current_revision, draft_version, spec_hash, created_at, updated_at, removed_at
	) VALUES(?, ?, ?, ?, 0, ?, '', ?, ?, 0)`, item.ID, item.Name, item.Description, BoolToInt(item.Enabled),
		item.DraftVersion, item.CreatedAt.UnixMilli(), item.UpdatedAt.UnixMilli()); err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, fmt.Errorf("insert workflow %s: %w", item.ID, err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_draft(workflow_id, version, spec_hash, spec_json, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?)`, draft.WorkflowID, draft.Version, draft.SpecHash, draft.SpecJSON,
		draft.CreatedAt.UnixMilli(), draft.UpdatedAt.UnixMilli()); err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, fmt.Errorf("insert initial workflow draft: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, fmt.Errorf("commit workflow with draft: %w", err)
	}
	storedWorkflow, err := s.GetWorkflow(ctx, item.ID)
	if err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, err
	}
	storedDraft, err := s.GetWorkflowDraft(ctx, item.ID)
	if err != nil {
		return workflows.Workflow{}, workflows.WorkflowDraft{}, err
	}
	return storedWorkflow, storedDraft, nil
}

func (s *workflowStore) GetWorkflow(ctx context.Context, workflowID string) (workflows.Workflow, error) {
	return s.getWorkflow(ctx, workflowID, false)
}

func (s *workflowStore) GetWorkflowIncludingRemoved(ctx context.Context, workflowID string) (workflows.Workflow, error) {
	return s.getWorkflow(ctx, workflowID, true)
}

func (s *workflowStore) getWorkflow(ctx context.Context, workflowID string, includeRemoved bool) (workflows.Workflow, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return workflows.Workflow{}, fmt.Errorf("workflow id is required")
	}
	query := selectWorkflowSQL() + ` WHERE id = ?`
	if !includeRemoved {
		query += ` AND removed_at = 0`
	}
	item, err := scanWorkflow(s.db.QueryRowContext(ctx, query, workflowID).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.Workflow{}, workflowNotFoundError(workflowID, err)
		}
		return workflows.Workflow{}, err
	}
	return item, nil
}

func (s *workflowStore) ListWorkflows(ctx context.Context, includeRemoved bool, limit, offset int) ([]workflows.Workflow, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	query := selectWorkflowSQL()
	if includeRemoved {
		query += ` ORDER BY updated_at DESC, id ASC LIMIT ? OFFSET ?`
	} else {
		query += ` WHERE removed_at = 0 ORDER BY updated_at DESC, id ASC LIMIT ? OFFSET ?`
	}
	rows, err := s.db.QueryContext(ctx, query, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("query workflows: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]workflows.Workflow, 0)
	for rows.Next() {
		item, err := scanWorkflow(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflows: %w", err)
	}
	return items, nil
}

func (s *workflowStore) UpdateWorkflow(ctx context.Context, item workflows.Workflow) (workflows.Workflow, error) {
	item.ID = strings.TrimSpace(item.ID)
	item.Name = strings.TrimSpace(item.Name)
	item.Description = strings.TrimSpace(item.Description)
	if item.ID == "" || item.Name == "" {
		return workflows.Workflow{}, fmt.Errorf("workflow id and name are required")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE workflow SET name = ?, description = ?, updated_at = ? WHERE id = ? AND removed_at = 0`,
		item.Name, item.Description, time.Now().UTC().UnixMilli(), item.ID)
	if err != nil {
		return workflows.Workflow{}, fmt.Errorf("update workflow %s: %w", item.ID, err)
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return workflows.Workflow{}, workflowNotFoundError(item.ID, nil)
	}
	return s.GetWorkflow(ctx, item.ID)
}

func (s *workflowStore) SetWorkflowEnabled(ctx context.Context, workflowID string, enabled bool) error {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return fmt.Errorf("workflow id is required")
	}
	now := time.Now().UTC().UnixMilli()
	result, err := s.db.ExecContext(ctx, `UPDATE workflow SET enabled = ?, updated_at = ? WHERE id = ? AND removed_at = 0`, BoolToInt(enabled), now, workflowID)
	if err != nil {
		return fmt.Errorf("set workflow enabled: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return workflowNotFoundError(workflowID, nil)
	}
	return nil
}

func (s *workflowStore) MarkWorkflowRemoved(ctx context.Context, workflowID string) error {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return fmt.Errorf("workflow id is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin remove workflow: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().UTC().UnixMilli()
	result, err := tx.ExecContext(ctx, `UPDATE workflow SET enabled = 0, removed_at = ?, updated_at = ? WHERE id = ? AND removed_at = 0`, now, now, workflowID)
	if err != nil {
		return fmt.Errorf("remove workflow %s: %w", workflowID, err)
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return workflowNotFoundError(workflowID, nil)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_trigger SET enabled = 0 WHERE workflow_id = ?`, workflowID); err != nil {
		return fmt.Errorf("disable removed workflow triggers: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit remove workflow: %w", err)
	}
	return nil
}

// SaveWorkflowDraft applies an optimistic update. expectedVersion must match
// the current workflow draft version; a successful write increments it once.
func (s *workflowStore) SaveWorkflowDraft(ctx context.Context, draft workflows.WorkflowDraft, expectedVersion int64) (workflows.WorkflowDraft, error) {
	draft.WorkflowID = strings.TrimSpace(draft.WorkflowID)
	draft.SpecHash = strings.TrimSpace(draft.SpecHash)
	if draft.WorkflowID == "" || draft.SpecHash == "" {
		return workflows.WorkflowDraft{}, fmt.Errorf("workflow draft requires workflow id and spec hash")
	}
	var err error
	if draft.SpecJSON, err = normalizeWorkflowJSON(draft.SpecJSON, "{}"); err != nil {
		return workflows.WorkflowDraft{}, fmt.Errorf("invalid workflow draft: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return workflows.WorkflowDraft{}, fmt.Errorf("begin save workflow draft: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var currentVersion int64
	var removedAt int64
	if err := tx.QueryRowContext(ctx, `SELECT draft_version, removed_at FROM workflow WHERE id = ?`, draft.WorkflowID).Scan(&currentVersion, &removedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.WorkflowDraft{}, workflowNotFoundError(draft.WorkflowID, err)
		}
		return workflows.WorkflowDraft{}, fmt.Errorf("query workflow draft version: %w", err)
	}
	if removedAt != 0 {
		return workflows.WorkflowDraft{}, workflowNotFoundError(draft.WorkflowID, nil)
	}
	if currentVersion != expectedVersion {
		return workflows.WorkflowDraft{}, workflowConflictError(draft.WorkflowID, fmt.Sprintf("draft version is %d, expected %d", currentVersion, expectedVersion))
	}
	draft.Version = currentVersion + 1
	draft.UpdatedAt = time.Now().UTC()
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_draft(workflow_id, version, spec_hash, spec_json, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(workflow_id) DO UPDATE SET version = excluded.version, spec_hash = excluded.spec_hash,
			spec_json = excluded.spec_json, updated_at = excluded.updated_at`,
		draft.WorkflowID, draft.Version, draft.SpecHash, draft.SpecJSON, draft.UpdatedAt.UnixMilli(), draft.UpdatedAt.UnixMilli()); err != nil {
		return workflows.WorkflowDraft{}, fmt.Errorf("save workflow draft: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow SET draft_version = ?, updated_at = ? WHERE id = ? AND draft_version = ?`,
		draft.Version, draft.UpdatedAt.UnixMilli(), draft.WorkflowID, expectedVersion)
	if err != nil {
		return workflows.WorkflowDraft{}, fmt.Errorf("advance workflow draft version: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return workflows.WorkflowDraft{}, workflowConflictError(draft.WorkflowID, "workflow draft changed concurrently")
	}
	if err := tx.Commit(); err != nil {
		return workflows.WorkflowDraft{}, fmt.Errorf("commit workflow draft: %w", err)
	}
	return s.GetWorkflowDraft(ctx, draft.WorkflowID)
}

func (s *workflowStore) GetWorkflowDraft(ctx context.Context, workflowID string) (workflows.WorkflowDraft, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return workflows.WorkflowDraft{}, fmt.Errorf("workflow id is required")
	}
	var draft workflows.WorkflowDraft
	var createdAt, updatedAt int64
	err := s.db.QueryRowContext(ctx, `SELECT workflow_id, version, spec_hash, spec_json, created_at, updated_at FROM workflow_draft WHERE workflow_id = ?`, workflowID).
		Scan(&draft.WorkflowID, &draft.Version, &draft.SpecHash, &draft.SpecJSON, &createdAt, &updatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.WorkflowDraft{}, domain.ResourceError(domain.ErrNotFound, "workflow draft", workflowID, fmt.Sprintf("workflow draft %s not found", workflowID), err)
		}
		return workflows.WorkflowDraft{}, fmt.Errorf("get workflow draft: %w", err)
	}
	draft.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	draft.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	return draft, nil
}

// PublishWorkflow atomically creates an immutable revision, moves the
// workflow's revision pointer, and replaces the active trigger projection.
func (s *workflowStore) PublishWorkflow(
	ctx context.Context,
	workflowID string,
	expectedDraftVersion int64,
	revision workflows.WorkflowRevision,
	triggers []workflows.WorkflowTrigger,
) (workflows.WorkflowRevision, bool, error) {
	return s.publishWorkflow(ctx, workflowID, expectedDraftVersion, revision, triggers, nil)
}

func (s *workflowStore) PublishWorkflowWithEnabled(
	ctx context.Context,
	workflowID string,
	expectedDraftVersion int64,
	revision workflows.WorkflowRevision,
	triggers []workflows.WorkflowTrigger,
	enabled *bool,
) (workflows.WorkflowRevision, bool, error) {
	return s.publishWorkflow(ctx, workflowID, expectedDraftVersion, revision, triggers, enabled)
}

func (s *workflowStore) publishWorkflow(
	ctx context.Context,
	workflowID string,
	expectedDraftVersion int64,
	revision workflows.WorkflowRevision,
	triggers []workflows.WorkflowTrigger,
	enabled *bool,
) (workflows.WorkflowRevision, bool, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return workflows.WorkflowRevision{}, false, fmt.Errorf("workflow id is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return workflows.WorkflowRevision{}, false, fmt.Errorf("begin publish workflow: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var currentRevision, draftVersion, removedAt int64
	var currentEnabled int
	if err := tx.QueryRowContext(ctx, `SELECT current_revision, draft_version, removed_at, enabled FROM workflow WHERE id = ?`, workflowID).
		Scan(&currentRevision, &draftVersion, &removedAt, &currentEnabled); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.WorkflowRevision{}, false, workflowNotFoundError(workflowID, err)
		}
		return workflows.WorkflowRevision{}, false, fmt.Errorf("query workflow for publish: %w", err)
	}
	if removedAt != 0 {
		return workflows.WorkflowRevision{}, false, workflowNotFoundError(workflowID, nil)
	}
	if draftVersion != expectedDraftVersion {
		return workflows.WorkflowRevision{}, false, workflowConflictError(workflowID, fmt.Sprintf("draft version is %d, expected %d", draftVersion, expectedDraftVersion))
	}
	var draft workflows.WorkflowDraft
	if err := tx.QueryRowContext(ctx, `SELECT workflow_id, version, spec_hash, spec_json, created_at, updated_at FROM workflow_draft WHERE workflow_id = ?`, workflowID).
		Scan(&draft.WorkflowID, &draft.Version, &draft.SpecHash, &draft.SpecJSON, new(int64), new(int64)); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.WorkflowRevision{}, false, domain.ResourceError(domain.ErrFailedPrecondition, "workflow", workflowID, "workflow has no draft to publish", err)
		}
		return workflows.WorkflowRevision{}, false, fmt.Errorf("query workflow draft for publish: %w", err)
	}
	if revision.SpecHash != "" && strings.TrimSpace(revision.SpecHash) != draft.SpecHash {
		return workflows.WorkflowRevision{}, false, workflowConflictError(workflowID, "published spec hash does not match the current draft")
	}
	if revision.SpecJSON != "" {
		normalized, normalizeErr := normalizeWorkflowJSON(revision.SpecJSON, "{}")
		if normalizeErr != nil {
			return workflows.WorkflowRevision{}, false, normalizeErr
		}
		if normalized != draft.SpecJSON {
			return workflows.WorkflowRevision{}, false, workflowConflictError(workflowID, "published spec does not match the current draft")
		}
	}
	if currentRevision > 0 {
		existing, lookupErr := getWorkflowRevisionTx(ctx, tx, workflowID, currentRevision)
		if lookupErr != nil {
			return workflows.WorkflowRevision{}, false, lookupErr
		}
		if existing.SpecHash == draft.SpecHash {
			if enabled != nil {
				if _, err := tx.ExecContext(ctx, `UPDATE workflow SET enabled = ?, updated_at = ? WHERE id = ?`, BoolToInt(*enabled), time.Now().UTC().UnixMilli(), workflowID); err != nil {
					return workflows.WorkflowRevision{}, false, fmt.Errorf("update workflow enablement during idempotent publish: %w", err)
				}
			}
			if err := tx.Commit(); err != nil {
				return workflows.WorkflowRevision{}, false, fmt.Errorf("commit idempotent workflow publish: %w", err)
			}
			return existing, false, nil
		}
	}
	revision = workflows.WorkflowRevision{
		WorkflowID: workflowID,
		Revision:   currentRevision + 1,
		SpecHash:   draft.SpecHash,
		SpecJSON:   draft.SpecJSON,
		CreatedAt:  time.Now().UTC(),
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_revision(workflow_id, revision, spec_hash, spec_json, created_at) VALUES(?, ?, ?, ?, ?)`,
		revision.WorkflowID, revision.Revision, revision.SpecHash, revision.SpecJSON, revision.CreatedAt.UnixMilli()); err != nil {
		return workflows.WorkflowRevision{}, false, fmt.Errorf("insert workflow revision %s/%d: %w", workflowID, revision.Revision, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM workflow_trigger WHERE workflow_id = ?`, workflowID); err != nil {
		return workflows.WorkflowRevision{}, false, fmt.Errorf("replace workflow triggers: %w", err)
	}
	for _, trigger := range triggers {
		trigger.WorkflowID = workflowID
		trigger.Revision = revision.Revision
		if err := insertWorkflowTrigger(ctx, tx, trigger); err != nil {
			return workflows.WorkflowRevision{}, false, err
		}
	}
	now := time.Now().UTC().UnixMilli()
	nextEnabled := currentEnabled
	if enabled != nil {
		nextEnabled = BoolToInt(*enabled)
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow SET current_revision = ?, spec_hash = ?, enabled = ?, updated_at = ?
		WHERE id = ? AND draft_version = ? AND current_revision = ?`, revision.Revision, revision.SpecHash, nextEnabled, now, workflowID, expectedDraftVersion, currentRevision)
	if err != nil {
		return workflows.WorkflowRevision{}, false, fmt.Errorf("advance workflow revision: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return workflows.WorkflowRevision{}, false, workflowConflictError(workflowID, "workflow changed concurrently during publish")
	}
	if err := tx.Commit(); err != nil {
		return workflows.WorkflowRevision{}, false, fmt.Errorf("commit workflow publish: %w", err)
	}
	return revision, true, nil
}

func (s *workflowStore) GetWorkflowRevision(ctx context.Context, workflowID string, revision int64) (workflows.WorkflowRevision, error) {
	item, err := getWorkflowRevisionTx(ctx, s.db, strings.TrimSpace(workflowID), revision)
	if err != nil {
		return workflows.WorkflowRevision{}, err
	}
	return item, nil
}

func (s *workflowStore) ListWorkflowRevisions(ctx context.Context, workflowID string, limit, offset int) ([]workflows.WorkflowRevision, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return nil, fmt.Errorf("workflow id is required")
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	rows, err := s.db.QueryContext(ctx, `SELECT workflow_id, revision, spec_hash, spec_json, created_at
		FROM workflow_revision WHERE workflow_id = ? ORDER BY revision DESC LIMIT ? OFFSET ?`, workflowID, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("query workflow revisions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]workflows.WorkflowRevision, 0)
	for rows.Next() {
		item, err := scanWorkflowRevision(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow revisions: %w", err)
	}
	return items, nil
}

func (s *workflowStore) ListWorkflowTriggers(ctx context.Context, workflowID string, enabledOnly bool) ([]workflows.WorkflowTrigger, error) {
	workflowID = strings.TrimSpace(workflowID)
	query := `SELECT workflow_id, revision, trigger_id, node_id, name, kind, enabled, config_json, start_sequence, next_fire_at, last_fired_at, updated_at
		FROM workflow_trigger WHERE workflow_id = ?`
	if enabledOnly {
		query += ` AND enabled = 1`
	}
	query += ` ORDER BY node_id ASC`
	rows, err := s.db.QueryContext(ctx, query, workflowID)
	if err != nil {
		return nil, fmt.Errorf("query workflow triggers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanWorkflowTriggers(rows)
}

func (s *workflowStore) ListDueWorkflowTriggers(ctx context.Context, kind workflows.TriggerKind, now time.Time, limit int) ([]workflows.WorkflowTrigger, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT t.workflow_id, t.revision, t.trigger_id, t.node_id, t.name, t.kind, t.enabled, t.config_json,
		t.start_sequence, t.next_fire_at, t.last_fired_at, t.updated_at
		FROM workflow_trigger t JOIN workflow w ON w.id = t.workflow_id
		WHERE t.enabled = 1 AND w.enabled = 1 AND w.removed_at = 0 AND t.kind = ?
			AND t.next_fire_at > 0 AND t.next_fire_at <= ?
		ORDER BY t.next_fire_at ASC, t.workflow_id ASC, t.node_id ASC LIMIT ?`, string(kind), now.UTC().UnixMilli(), limit)
	if err != nil {
		return nil, fmt.Errorf("query due workflow triggers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanWorkflowTriggers(rows)
}

func (s *workflowStore) ListEnabledWorkflowTriggersByKind(ctx context.Context, kind workflows.TriggerKind, limit int) ([]workflows.WorkflowTrigger, error) {
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	rows, err := s.db.QueryContext(ctx, `SELECT t.workflow_id, t.revision, t.trigger_id, t.node_id, t.name, t.kind, t.enabled, t.config_json,
		t.start_sequence, t.next_fire_at, t.last_fired_at, t.updated_at
		FROM workflow_trigger t JOIN workflow w ON w.id = t.workflow_id
		WHERE t.enabled = 1 AND w.enabled = 1 AND w.removed_at = 0 AND t.kind = ?
		ORDER BY t.workflow_id ASC, t.trigger_id ASC LIMIT ?`, string(kind), limit)
	if err != nil {
		return nil, fmt.Errorf("query enabled workflow triggers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanWorkflowTriggers(rows)
}

func (s *workflowStore) SetWorkflowTriggerEnabled(ctx context.Context, workflowID, triggerID string, enabled bool) error {
	workflowID = strings.TrimSpace(workflowID)
	triggerID = strings.TrimSpace(triggerID)
	if workflowID == "" || triggerID == "" {
		return fmt.Errorf("workflow and trigger ids are required")
	}
	// Event and webhook triggers share the durable event log. On a real
	// disabled -> enabled transition, move their start sequence to the current
	// high-water mark in the same SQLite statement. This prevents events that
	// arrived while the trigger was disabled from being replayed, while an
	// idempotent enabled -> enabled request leaves the cursor untouched.
	enabledInt := BoolToInt(enabled)
	result, err := s.db.ExecContext(ctx, `UPDATE workflow_trigger
		SET start_sequence = CASE
			WHEN enabled = 0 AND ? = 1 AND kind IN (?, ?)
				THEN COALESCE((SELECT MAX(sequence) FROM event), 0)
			ELSE start_sequence
		END,
		enabled = ?, updated_at = ?
		WHERE workflow_id = ? AND trigger_id = ?`,
		enabledInt, string(workflows.TriggerKindEvent), string(workflows.TriggerKindWebhook), enabledInt,
		time.Now().UTC().UnixMilli(), workflowID, triggerID)
	if err != nil {
		return fmt.Errorf("set workflow trigger enabled: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return domain.ResourceError(domain.ErrNotFound, "workflow trigger", workflowID+"/"+triggerID, "workflow trigger not found", nil)
	}
	return nil
}

func (s *workflowStore) MarkWorkflowTriggerFired(ctx context.Context, workflowID, triggerID string, lastFiredAt, nextFireAt time.Time) (bool, error) {
	result, err := s.db.ExecContext(ctx, `UPDATE workflow_trigger SET last_fired_at = ?, next_fire_at = ?, updated_at = ?
		WHERE workflow_id = ? AND trigger_id = ? AND enabled = 1`, unixMilliOrZero(lastFiredAt), unixMilliOrZero(nextFireAt),
		time.Now().UTC().UnixMilli(), strings.TrimSpace(workflowID), strings.TrimSpace(triggerID))
	if err != nil {
		return false, fmt.Errorf("mark workflow trigger fired: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read workflow trigger update count: %w", err)
	}
	return affected == 1, nil
}

type workflowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func getWorkflowRevisionTx(ctx context.Context, queryer workflowQueryer, workflowID string, revision int64) (workflows.WorkflowRevision, error) {
	item, err := scanWorkflowRevision(queryer.QueryRowContext(ctx, `SELECT workflow_id, revision, spec_hash, spec_json, created_at
		FROM workflow_revision WHERE workflow_id = ? AND revision = ?`, workflowID, revision).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			id := fmt.Sprintf("%s/%d", workflowID, revision)
			return workflows.WorkflowRevision{}, domain.ResourceError(domain.ErrNotFound, "workflow revision", id, fmt.Sprintf("workflow revision %s not found", id), err)
		}
		return workflows.WorkflowRevision{}, err
	}
	return item, nil
}

func insertWorkflowTrigger(ctx context.Context, tx *sql.Tx, trigger workflows.WorkflowTrigger) error {
	trigger.NodeID = strings.TrimSpace(trigger.NodeID)
	trigger.ID = strings.TrimSpace(trigger.ID)
	trigger.Name = strings.TrimSpace(trigger.Name)
	trigger.ConfigJSON = strings.TrimSpace(trigger.ConfigJSON)
	if trigger.ID == "" || trigger.NodeID == "" || strings.TrimSpace(string(trigger.Kind)) == "" {
		return fmt.Errorf("workflow trigger requires trigger id, node id, and kind")
	}
	var err error
	if trigger.ConfigJSON, err = normalizeWorkflowJSON(trigger.ConfigJSON, "{}"); err != nil {
		return fmt.Errorf("invalid workflow trigger %s: %w", trigger.NodeID, err)
	}
	if trigger.UpdatedAt.IsZero() {
		trigger.UpdatedAt = time.Now().UTC()
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO workflow_trigger(
		workflow_id, revision, trigger_id, node_id, name, kind, enabled, config_json, start_sequence, next_fire_at, last_fired_at, updated_at
	) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, trigger.WorkflowID, trigger.Revision, trigger.ID, trigger.NodeID, trigger.Name,
		string(trigger.Kind), BoolToInt(trigger.Enabled), trigger.ConfigJSON, trigger.StartSequence, unixMilliOrZero(trigger.NextFireAt),
		unixMilliOrZero(trigger.LastFiredAt), trigger.UpdatedAt.UnixMilli())
	if err != nil {
		return fmt.Errorf("insert workflow trigger %s/%s: %w", trigger.WorkflowID, trigger.NodeID, err)
	}
	return nil
}

func selectWorkflowSQL() string {
	return `SELECT id, name, description, enabled, current_revision, draft_version, spec_hash, created_at, updated_at, removed_at FROM workflow`
}

func scanWorkflow(scan func(...any) error) (workflows.Workflow, error) {
	var item workflows.Workflow
	var enabled int
	var createdAt, updatedAt, removedAt int64
	if err := scan(&item.ID, &item.Name, &item.Description, &enabled, &item.CurrentRevision, &item.DraftVersion,
		&item.SpecHash, &createdAt, &updatedAt, &removedAt); err != nil {
		return workflows.Workflow{}, fmt.Errorf("scan workflow: %w", err)
	}
	item.Enabled = enabled != 0
	item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	item.RemovedAt = storeutil.ParseStoredUnixTimeAuto(removedAt)
	return item, nil
}

func scanWorkflowRevision(scan func(...any) error) (workflows.WorkflowRevision, error) {
	var item workflows.WorkflowRevision
	var createdAt int64
	if err := scan(&item.WorkflowID, &item.Revision, &item.SpecHash, &item.SpecJSON, &createdAt); err != nil {
		return workflows.WorkflowRevision{}, fmt.Errorf("scan workflow revision: %w", err)
	}
	item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	return item, nil
}

func scanWorkflowTriggers(rows *sql.Rows) ([]workflows.WorkflowTrigger, error) {
	items := make([]workflows.WorkflowTrigger, 0)
	for rows.Next() {
		var item workflows.WorkflowTrigger
		var kind string
		var enabled int
		var nextFireAt, lastFiredAt, updatedAt int64
		if err := rows.Scan(&item.WorkflowID, &item.Revision, &item.ID, &item.NodeID, &item.Name, &kind, &enabled, &item.ConfigJSON,
			&item.StartSequence, &nextFireAt, &lastFiredAt, &updatedAt); err != nil {
			return nil, fmt.Errorf("scan workflow trigger: %w", err)
		}
		item.Kind = workflows.TriggerKind(kind)
		item.Enabled = enabled != 0
		item.NextFireAt = storeutil.ParseStoredUnixTimeAuto(nextFireAt)
		item.LastFiredAt = storeutil.ParseStoredUnixTimeAuto(lastFiredAt)
		item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow triggers: %w", err)
	}
	return items, nil
}

func normalizeWorkflowJSON(value, fallback string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		value = fallback
	}
	if !json.Valid([]byte(value)) {
		return "", fmt.Errorf("invalid JSON")
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, []byte(value)); err != nil {
		return "", fmt.Errorf("compact JSON: %w", err)
	}
	return compact.String(), nil
}

func workflowNotFoundError(workflowID string, cause error) error {
	return domain.ResourceError(domain.ErrNotFound, "workflow", workflowID, fmt.Sprintf("workflow %s not found", workflowID), cause)
}

func workflowConflictError(workflowID, reason string) error {
	return domain.ResourceError(domain.ErrConflict, "workflow", workflowID, reason, nil)
}

func unixMilliOrZero(value time.Time) int64 {
	if value.IsZero() {
		return 0
	}
	return value.UTC().UnixMilli()
}

func normalizeNewWorkflow(item workflows.Workflow) (workflows.Workflow, error) {
	item.ID = strings.TrimSpace(item.ID)
	item.Name = strings.TrimSpace(item.Name)
	item.Description = strings.TrimSpace(item.Description)
	if item.ID == "" {
		item.ID = uuid.NewString()
	}
	if item.Name == "" {
		return workflows.Workflow{}, fmt.Errorf("workflow name is required")
	}
	now := time.Now().UTC()
	if item.CreatedAt.IsZero() {
		item.CreatedAt = now
	}
	if item.UpdatedAt.IsZero() {
		item.UpdatedAt = now
	}
	item.CurrentRevision = 0
	item.DraftVersion = 0
	item.SpecHash = ""
	item.RemovedAt = time.Time{}
	return item, nil
}
