package configstore

import (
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

func (s *workflowStore) CreateWorkflowRun(ctx context.Context, run workflows.WorkflowRun, nodes []workflows.WorkflowNodeRun) (workflows.WorkflowRun, bool, error) {
	run.ID = strings.TrimSpace(run.ID)
	run.WorkflowID = strings.TrimSpace(run.WorkflowID)
	run.WorkflowName = strings.TrimSpace(run.WorkflowName)
	run.TriggerID = strings.TrimSpace(run.TriggerID)
	run.TriggerNodeID = strings.TrimSpace(run.TriggerNodeID)
	run.ClientRequestID = strings.TrimSpace(run.ClientRequestID)
	if run.ID == "" {
		run.ID = uuid.NewString()
	}
	if run.WorkflowID == "" || run.Revision <= 0 {
		return workflows.WorkflowRun{}, false, fmt.Errorf("workflow run requires workflow id and revision")
	}
	if run.Status == "" {
		run.Status = workflows.RunStatusQueued
	}
	if !run.Status.Valid() {
		return workflows.WorkflowRun{}, false, fmt.Errorf("invalid workflow run status %q", run.Status)
	}
	if run.ConcurrencyPolicy == "" {
		run.ConcurrencyPolicy = workflows.WorkflowConcurrencySerial
	}
	if run.ConcurrencyPolicy != workflows.WorkflowConcurrencySerial && run.ConcurrencyPolicy != workflows.WorkflowConcurrencyParallel {
		return workflows.WorkflowRun{}, false, fmt.Errorf("invalid workflow concurrency policy %q", run.ConcurrencyPolicy)
	}
	if run.MaxParallelNodes == 0 {
		run.MaxParallelNodes = workflows.DefaultMaxParallelNodes
	}
	if run.MaxParallelNodes < 1 || run.MaxParallelNodes > 256 {
		return workflows.WorkflowRun{}, false, fmt.Errorf("workflow run max parallel nodes must be between 1 and 256")
	}
	var err error
	if run.InputJSON, err = normalizeWorkflowJSON(run.InputJSON, "{}"); err != nil {
		return workflows.WorkflowRun{}, false, fmt.Errorf("invalid workflow trigger input: %w", err)
	}
	if err := validateWorkflowInlineValue("workflow trigger input", run.InputJSON); err != nil {
		return workflows.WorkflowRun{}, false, err
	}
	if run.OutputJSON, err = normalizeWorkflowJSON(run.OutputJSON, "{}"); err != nil {
		return workflows.WorkflowRun{}, false, fmt.Errorf("invalid workflow output: %w", err)
	}
	if err := validateWorkflowInlineValue("workflow output", run.OutputJSON); err != nil {
		return workflows.WorkflowRun{}, false, err
	}
	if run.FrozenAgentsJSON, err = normalizeWorkflowJSON(run.FrozenAgentsJSON, "{}"); err != nil {
		return workflows.WorkflowRun{}, false, fmt.Errorf("invalid frozen agent snapshot: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return workflows.WorkflowRun{}, false, fmt.Errorf("begin create workflow run: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if run.ClientRequestID != "" {
		existing, found, lookupErr := findWorkflowRunByClientRequestTx(ctx, tx, run.WorkflowID, run.ClientRequestID)
		if lookupErr != nil {
			return workflows.WorkflowRun{}, false, lookupErr
		}
		if found {
			return existing, false, nil
		}
	}
	revision, err := getWorkflowRevisionTx(ctx, tx, run.WorkflowID, run.Revision)
	if err != nil {
		return workflows.WorkflowRun{}, false, err
	}
	if run.SpecHash == "" {
		run.SpecHash = revision.SpecHash
	} else if strings.TrimSpace(run.SpecHash) != revision.SpecHash {
		return workflows.WorkflowRun{}, false, workflowConflictError(run.WorkflowID, "run spec hash does not match the published revision")
	}
	if run.WorkflowName == "" {
		if err := tx.QueryRowContext(ctx, `SELECT name FROM workflow WHERE id = ?`, run.WorkflowID).Scan(&run.WorkflowName); err != nil {
			return workflows.WorkflowRun{}, false, fmt.Errorf("query workflow run name: %w", err)
		}
	}
	if run.TotalNodeCount == 0 {
		run.TotalNodeCount = len(nodes)
	}
	now := time.Now().UTC()
	if run.CreatedAt.IsZero() {
		run.CreatedAt = now
	}
	if run.UpdatedAt.IsZero() {
		run.UpdatedAt = now
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO workflow_run(
		id, workflow_id, workflow_name, revision, spec_hash, trigger_id, trigger_node_id, client_request_id,
		input_json, input_artifact_ref, output_json, output_artifact_ref, frozen_agents_json,
		status, error, artifacts_dir, correlation_id, parent_event_id, parent_run_id, event_chain_depth, concurrency_policy, max_parallel_nodes,
		total_node_count, completed_node_count, failed_node_count, cancel_reason,
		created_at, started_at, completed_at, updated_at, cancel_requested_at
	) VALUES(
		?, ?, ?, ?, ?, ?, ?, ?,
		?, ?, ?, ?, ?,
		?, ?, ?, ?, ?, ?, ?, ?, ?,
		?, ?, ?, ?,
		?, ?, ?, ?, ?
	)`,
		run.ID, run.WorkflowID, run.WorkflowName, run.Revision, run.SpecHash, run.TriggerID, run.TriggerNodeID, run.ClientRequestID,
		run.InputJSON, strings.TrimSpace(run.InputArtifactRef), run.OutputJSON, strings.TrimSpace(run.OutputArtifactRef), run.FrozenAgentsJSON,
		string(run.Status), strings.TrimSpace(run.Error), strings.TrimSpace(run.ArtifactsDir), strings.TrimSpace(run.CorrelationID),
		strings.TrimSpace(run.ParentEventID), strings.TrimSpace(run.ParentRunID), run.EventChainDepth, string(run.ConcurrencyPolicy), run.MaxParallelNodes, run.TotalNodeCount,
		run.CompletedNodeCount, run.FailedNodeCount, strings.TrimSpace(run.CancelReason), run.CreatedAt.UnixMilli(), unixMilliOrZero(run.StartedAt),
		unixMilliOrZero(run.CompletedAt), run.UpdatedAt.UnixMilli(), unixMilliOrZero(run.CancelRequestedAt),
	)
	if err != nil {
		return workflows.WorkflowRun{}, false, fmt.Errorf("insert workflow run %s: %w", run.ID, err)
	}
	seenNodes := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		node.RunID = run.ID
		node.WorkflowID = run.WorkflowID
		node.Revision = run.Revision
		node.NodeID = strings.TrimSpace(node.NodeID)
		if node.NodeID == "" {
			return workflows.WorkflowRun{}, false, fmt.Errorf("workflow node id is required")
		}
		if _, exists := seenNodes[node.NodeID]; exists {
			return workflows.WorkflowRun{}, false, fmt.Errorf("duplicate workflow node %q", node.NodeID)
		}
		seenNodes[node.NodeID] = struct{}{}
		if node.Status == "" {
			node.Status = workflows.NodeStatusBlocked
		}
		if !node.Status.Valid() {
			return workflows.WorkflowRun{}, false, fmt.Errorf("invalid workflow node %s status %q", node.NodeID, node.Status)
		}
		if node.InputJSON, err = normalizeWorkflowJSON(node.InputJSON, "{}"); err != nil {
			return workflows.WorkflowRun{}, false, fmt.Errorf("invalid workflow node %s input: %w", node.NodeID, err)
		}
		if err := validateWorkflowInlineValue("workflow node "+node.NodeID+" input", node.InputJSON); err != nil {
			return workflows.WorkflowRun{}, false, err
		}
		if node.OutputJSON, err = normalizeWorkflowJSON(node.OutputJSON, "{}"); err != nil {
			return workflows.WorkflowRun{}, false, fmt.Errorf("invalid workflow node %s output: %w", node.NodeID, err)
		}
		if err := validateWorkflowInlineValue("workflow node "+node.NodeID+" output", node.OutputJSON); err != nil {
			return workflows.WorkflowRun{}, false, err
		}
		if len(node.RawOutput) > workflows.MaxInlineWorkflowJSONBytes {
			return workflows.WorkflowRun{}, false, fmt.Errorf("workflow node %s raw output exceeds SQLite inline limit of %d bytes", node.NodeID, workflows.MaxInlineWorkflowJSONBytes)
		}
		artifactsJSON, marshalErr := marshalWorkflowArtifacts(node.Artifacts)
		if marshalErr != nil {
			return workflows.WorkflowRun{}, false, fmt.Errorf("encode workflow node %s artifacts: %w", node.NodeID, marshalErr)
		}
		node.CreatedAt = run.CreatedAt
		node.UpdatedAt = run.CreatedAt
		if node.Status == workflows.NodeStatusReady && node.ReadyAt.IsZero() {
			node.ReadyAt = run.CreatedAt
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_node_run(
			run_id, workflow_id, revision, node_id, node_name, node_type, status, input_json, input_artifact_ref, output_json, raw_output,
			error, artifact_ref, artifacts_json, attempt_count, max_attempts, sandbox_id, sandbox_group,
			ready_at, lease_owner, lease_until, created_at, started_at, completed_at, updated_at
		) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			node.RunID, node.WorkflowID, node.Revision, node.NodeID, strings.TrimSpace(node.NodeName), string(node.NodeType),
			string(node.Status), node.InputJSON, strings.TrimSpace(node.InputArtifactRef), node.OutputJSON, node.RawOutput, strings.TrimSpace(node.Error),
			strings.TrimSpace(node.ArtifactRef), artifactsJSON, node.AttemptCount, node.MaxAttempts, strings.TrimSpace(node.SandboxID), strings.TrimSpace(node.SandboxGroup),
			unixMilliOrZero(node.ReadyAt), strings.TrimSpace(node.LeaseOwner),
			unixMilliOrZero(node.LeaseUntil), node.CreatedAt.UnixMilli(), unixMilliOrZero(node.StartedAt),
			unixMilliOrZero(node.CompletedAt), node.UpdatedAt.UnixMilli()); err != nil {
			return workflows.WorkflowRun{}, false, fmt.Errorf("insert workflow node run %s/%s: %w", run.ID, node.NodeID, err)
		}
	}
	if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{
		RunID: run.ID, Type: workflows.RunEventRunQueued, RunStatus: workflows.RunStatusQueued, PayloadJSON: "{}", CreatedAt: run.CreatedAt,
	}); err != nil {
		return workflows.WorkflowRun{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return workflows.WorkflowRun{}, false, fmt.Errorf("commit workflow run: %w", err)
	}
	return run, true, nil
}

func (s *workflowStore) GetWorkflowRun(ctx context.Context, runID string) (workflows.WorkflowRun, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return workflows.WorkflowRun{}, fmt.Errorf("workflow run id is required")
	}
	item, err := scanWorkflowRun(s.db.QueryRowContext(ctx, selectWorkflowRunSQL()+` WHERE id = ?`, runID).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.WorkflowRun{}, workflowRunNotFoundError(runID, err)
		}
		return workflows.WorkflowRun{}, err
	}
	return item, nil
}

func (s *workflowStore) FindWorkflowRunByClientRequest(ctx context.Context, workflowID, clientRequestID string) (workflows.WorkflowRun, bool, error) {
	return findWorkflowRunByClientRequestTx(ctx, s.db, strings.TrimSpace(workflowID), strings.TrimSpace(clientRequestID))
}

func (s *workflowStore) ListWorkflowRuns(ctx context.Context, workflowID string, status workflows.RunStatus, limit, offset int) ([]workflows.WorkflowRun, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	clauses := make([]string, 0, 2)
	args := make([]any, 0, 4)
	if workflowID = strings.TrimSpace(workflowID); workflowID != "" {
		clauses = append(clauses, "workflow_id = ?")
		args = append(args, workflowID)
	}
	if status != "" {
		if !status.Valid() {
			return nil, fmt.Errorf("invalid workflow run status %q", status)
		}
		clauses = append(clauses, "status = ?")
		args = append(args, string(status))
	}
	query := selectWorkflowRunSQL()
	if len(clauses) > 0 {
		query += ` WHERE ` + strings.Join(clauses, ` AND `)
	}
	query += ` ORDER BY created_at DESC, id ASC LIMIT ? OFFSET ?`
	args = append(args, limit, offset)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query workflow runs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]workflows.WorkflowRun, 0)
	for rows.Next() {
		item, err := scanWorkflowRun(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow runs: %w", err)
	}
	return items, nil
}

func (s *workflowStore) MarkWorkflowRunStarted(ctx context.Context, runID string, startedAt time.Time) (bool, error) {
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin start workflow run: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE workflow_run SET status = ?, started_at = CASE WHEN started_at = 0 THEN ? ELSE started_at END, updated_at = ?
		WHERE id = ? AND status = ?`, string(workflows.RunStatusRunning), startedAt.UnixMilli(), startedAt.UnixMilli(), strings.TrimSpace(runID), string(workflows.RunStatusQueued))
	if err != nil {
		return false, fmt.Errorf("start workflow run: %w", err)
	}
	affected, _ := result.RowsAffected()
	if affected == 1 {
		if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{RunID: runID, Type: workflows.RunEventRunStarted, RunStatus: workflows.RunStatusRunning, PayloadJSON: "{}", CreatedAt: startedAt}); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit start workflow run: %w", err)
	}
	return affected == 1, nil
}

func (s *workflowStore) RequestWorkflowRunCancel(ctx context.Context, runID string, requestedAt time.Time) (bool, error) {
	return s.RequestWorkflowRunCancelWithReason(ctx, runID, "", requestedAt)
}

func (s *workflowStore) RequestWorkflowRunCancelWithReason(ctx context.Context, runID, reason string, requestedAt time.Time) (bool, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return false, fmt.Errorf("workflow run id is required")
	}
	if requestedAt.IsZero() {
		requestedAt = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin cancel workflow run: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE workflow_run SET status = ?, cancel_reason = ?, cancel_requested_at = ?, updated_at = ?
		WHERE id = ? AND status IN (?, ?)`, string(workflows.RunStatusCanceling), strings.TrimSpace(reason), requestedAt.UnixMilli(), requestedAt.UnixMilli(), runID,
		string(workflows.RunStatusQueued), string(workflows.RunStatusRunning))
	if err != nil {
		return false, fmt.Errorf("request workflow run cancel: %w", err)
	}
	affected, _ := result.RowsAffected()
	if affected == 1 {
		if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{RunID: runID, Type: workflows.RunEventRunCancelRequested, RunStatus: workflows.RunStatusCanceling, PayloadJSON: "{}", CreatedAt: requestedAt}); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit workflow run cancel request: %w", err)
	}
	return affected == 1, nil
}

func (s *workflowStore) UpdateWorkflowRunOutput(ctx context.Context, runID, outputJSON, artifactRef string) (bool, error) {
	var err error
	if outputJSON, err = normalizeWorkflowJSON(outputJSON, "{}"); err != nil {
		return false, fmt.Errorf("invalid workflow run output: %w", err)
	}
	if err := validateWorkflowInlineValue("workflow run output", outputJSON); err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE workflow_run SET output_json = ?, output_artifact_ref = ?, updated_at = ? WHERE id = ? AND status IN (?, ?)`,
		outputJSON, strings.TrimSpace(artifactRef), time.Now().UTC().UnixMilli(), strings.TrimSpace(runID), string(workflows.RunStatusRunning), string(workflows.RunStatusCanceling))
	if err != nil {
		return false, fmt.Errorf("update workflow run output: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read workflow run output update count: %w", err)
	}
	return affected == 1, nil
}

func (s *workflowStore) FinishWorkflowRun(ctx context.Context, runID string, status workflows.RunStatus, errorText string, completedAt time.Time) (bool, error) {
	if !status.Terminal() {
		return false, fmt.Errorf("workflow run terminal status is required")
	}
	if completedAt.IsZero() {
		completedAt = time.Now().UTC()
	}
	eventType := workflows.RunEventRunSucceeded
	switch status {
	case workflows.RunStatusFailed:
		eventType = workflows.RunEventRunFailed
	case workflows.RunStatusCanceled:
		eventType = workflows.RunEventRunCanceled
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin finish workflow run: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	allowedStatuses := []workflows.RunStatus{workflows.RunStatusQueued, workflows.RunStatusRunning}
	if status == workflows.RunStatusCanceled {
		allowedStatuses = append(allowedStatuses, workflows.RunStatusCanceling)
	}
	placeholders := make([]string, len(allowedStatuses))
	args := []any{string(status), strings.TrimSpace(errorText), completedAt.UnixMilli(), completedAt.UnixMilli(), strings.TrimSpace(runID)}
	for index, allowed := range allowedStatuses {
		placeholders[index] = "?"
		args = append(args, string(allowed))
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_run SET status = ?, error = ?, completed_at = ?, updated_at = ?
		WHERE id = ? AND status IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return false, fmt.Errorf("finish workflow run: %w", err)
	}
	affected, _ := result.RowsAffected()
	if affected == 1 {
		payload, _ := normalizeWorkflowJSON(fmt.Sprintf(`{"error":%q}`, strings.TrimSpace(errorText)), "{}")
		if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{RunID: runID, Type: eventType, RunStatus: status, PayloadJSON: payload, CreatedAt: completedAt}); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit finish workflow run: %w", err)
	}
	return affected == 1, nil
}

func (s *workflowStore) GetWorkflowNodeRun(ctx context.Context, runID, nodeID string) (workflows.WorkflowNodeRun, error) {
	item, err := scanWorkflowNodeRun(s.db.QueryRowContext(ctx, selectWorkflowNodeRunSQL()+` WHERE run_id = ? AND node_id = ?`,
		strings.TrimSpace(runID), strings.TrimSpace(nodeID)).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			id := strings.TrimSpace(runID) + "/" + strings.TrimSpace(nodeID)
			return workflows.WorkflowNodeRun{}, domain.ResourceError(domain.ErrNotFound, "workflow node run", id, "workflow node run not found", err)
		}
		return workflows.WorkflowNodeRun{}, err
	}
	return item, nil
}

func (s *workflowStore) ListWorkflowNodeRuns(ctx context.Context, runID string) ([]workflows.WorkflowNodeRun, error) {
	rows, err := s.db.QueryContext(ctx, selectWorkflowNodeRunSQL()+` WHERE run_id = ? ORDER BY created_at ASC, node_id ASC`, strings.TrimSpace(runID))
	if err != nil {
		return nil, fmt.Errorf("query workflow node runs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]workflows.WorkflowNodeRun, 0)
	for rows.Next() {
		item, err := scanWorkflowNodeRun(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow node runs: %w", err)
	}
	return items, nil
}

func (s *workflowStore) SetWorkflowNodeReady(ctx context.Context, runID, nodeID, inputJSON, inputArtifactRef string, readyAt time.Time) (bool, error) {
	var err error
	if inputJSON, err = normalizeWorkflowJSON(inputJSON, "{}"); err != nil {
		return false, fmt.Errorf("invalid workflow node input: %w", err)
	}
	if err := validateWorkflowInlineValue("workflow node input", inputJSON); err != nil {
		return false, err
	}
	if readyAt.IsZero() {
		readyAt = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin ready workflow node: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE workflow_node_run SET status = ?, input_json = ?, input_artifact_ref = ?, ready_at = ?, lease_owner = '', lease_until = 0, updated_at = ?
		WHERE run_id = ? AND node_id = ? AND status IN (?, ?)`, string(workflows.NodeStatusReady), inputJSON, strings.TrimSpace(inputArtifactRef), readyAt.UnixMilli(), readyAt.UnixMilli(),
		strings.TrimSpace(runID), strings.TrimSpace(nodeID), string(workflows.NodeStatusBlocked), string(workflows.NodeStatusRetryWait))
	if err != nil {
		return false, fmt.Errorf("ready workflow node: %w", err)
	}
	affected, _ := result.RowsAffected()
	if affected == 1 {
		if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{RunID: runID, Type: workflows.RunEventNodeReady, NodeID: nodeID, NodeStatus: workflows.NodeStatusReady, PayloadJSON: "{}", CreatedAt: readyAt}); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit ready workflow node: %w", err)
	}
	return affected == 1, nil
}

// ClaimReadyWorkflowNode atomically claims one runnable node and creates its
// attempt. The transaction ends before any external executor is called.
func (s *workflowStore) ClaimReadyWorkflowNode(ctx context.Context, owner string, now, leaseUntil time.Time) (workflows.WorkflowNodeRun, workflows.WorkflowNodeAttempt, bool, error) {
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("workflow node lease owner is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if !leaseUntil.After(now) {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("workflow node lease must expire after claim time")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("begin claim workflow node: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var runID, nodeID string
	err = tx.QueryRowContext(ctx, `SELECT n.run_id, n.node_id
		FROM workflow_node_run n JOIN workflow_run r ON r.id = n.run_id
		WHERE n.status IN (?, ?) AND (n.ready_at = 0 OR n.ready_at <= ?) AND (n.lease_until = 0 OR n.lease_until <= ?)
			AND r.status IN (?, ?)
			AND (SELECT COUNT(*) FROM workflow_node_run active WHERE active.run_id = n.run_id AND active.status = ?) < r.max_parallel_nodes
			AND (n.sandbox_group = '' OR NOT EXISTS (
				SELECT 1 FROM workflow_node_run grouped
				WHERE grouped.run_id = n.run_id AND grouped.sandbox_group = n.sandbox_group AND grouped.status = ?
			))
			AND (r.concurrency_policy = ? OR NOT EXISTS (
				SELECT 1 FROM workflow_run prior
				WHERE prior.workflow_id = r.workflow_id AND prior.id != r.id
					AND prior.status IN (?, ?, ?)
					AND (prior.created_at < r.created_at OR (prior.created_at = r.created_at AND prior.id < r.id))
			))
		ORDER BY r.created_at ASC, n.ready_at ASC, n.run_id ASC, n.node_id ASC LIMIT 1`,
		string(workflows.NodeStatusReady), string(workflows.NodeStatusRetryWait), now.UnixMilli(), now.UnixMilli(),
		string(workflows.RunStatusQueued), string(workflows.RunStatusRunning), string(workflows.NodeStatusRunning), string(workflows.NodeStatusRunning),
		string(workflows.WorkflowConcurrencyParallel), string(workflows.RunStatusQueued), string(workflows.RunStatusRunning), string(workflows.RunStatusCanceling)).Scan(&runID, &nodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, nil
	}
	if err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("select ready workflow node: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_node_run SET status = ?, lease_owner = ?, lease_until = ?, attempt_count = attempt_count + 1,
		started_at = CASE WHEN started_at = 0 THEN ? ELSE started_at END, updated_at = ?
		WHERE run_id = ? AND node_id = ? AND status IN (?, ?) AND (ready_at = 0 OR ready_at <= ?) AND (lease_until = 0 OR lease_until <= ?)`,
		string(workflows.NodeStatusRunning), owner, leaseUntil.UnixMilli(), now.UnixMilli(), now.UnixMilli(), runID, nodeID,
		string(workflows.NodeStatusReady), string(workflows.NodeStatusRetryWait), now.UnixMilli(), now.UnixMilli())
	if err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("claim workflow node: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, nil
	}
	node, err := scanWorkflowNodeRun(tx.QueryRowContext(ctx, selectWorkflowNodeRunSQL()+` WHERE run_id = ? AND node_id = ?`, runID, nodeID).Scan)
	if err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, err
	}
	attempt := workflows.WorkflowNodeAttempt{
		ID:               uuid.NewString(),
		RunID:            runID,
		NodeID:           nodeID,
		ExecutionID:      uuid.NewString(),
		IdempotencyKey:   runID + "/" + nodeID,
		Number:           node.AttemptCount,
		Status:           workflows.AttemptStatusRunning,
		InputJSON:        node.InputJSON,
		InputArtifactRef: node.InputArtifactRef,
		OutputJSON:       "{}",
		LeaseOwner:       owner,
		LeaseUntil:       leaseUntil.UTC(),
		CreatedAt:        now.UTC(),
		StartedAt:        now.UTC(),
		UpdatedAt:        now.UTC(),
	}
	artifactsJSON, err := marshalWorkflowArtifacts(attempt.Artifacts)
	if err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_node_attempt(
		id, run_id, node_id, execution_id, idempotency_key, number, status, input_json, input_artifact_ref, output_json, artifact_ref, raw_output, error,
		output_truncated, artifacts_json, lease_owner, lease_until, created_at, started_at, completed_at, updated_at
	) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', '', '', 0, ?, ?, ?, ?, ?, 0, ?)`, attempt.ID, attempt.RunID, attempt.NodeID, attempt.ExecutionID,
		attempt.IdempotencyKey, attempt.Number, string(attempt.Status), attempt.InputJSON, strings.TrimSpace(attempt.InputArtifactRef), attempt.OutputJSON, artifactsJSON,
		attempt.LeaseOwner, attempt.LeaseUntil.UnixMilli(),
		attempt.CreatedAt.UnixMilli(), attempt.StartedAt.UnixMilli(), attempt.UpdatedAt.UnixMilli()); err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("insert workflow node attempt: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_run SET status = ?, started_at = CASE WHEN started_at = 0 THEN ? ELSE started_at END, updated_at = ?
		WHERE id = ? AND status = ?`, string(workflows.RunStatusRunning), now.UnixMilli(), now.UnixMilli(), runID, string(workflows.RunStatusQueued)); err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("start claimed workflow run: %w", err)
	}
	if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{
		RunID: runID, Type: workflows.RunEventNodeStarted, NodeID: nodeID, AttemptID: attempt.ID, NodeStatus: workflows.NodeStatusRunning, PayloadJSON: "{}", CreatedAt: now,
	}); err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return workflows.WorkflowNodeRun{}, workflows.WorkflowNodeAttempt{}, false, fmt.Errorf("commit workflow node claim: %w", err)
	}
	return node, attempt, true, nil
}

func (s *workflowStore) RenewWorkflowNodeLease(ctx context.Context, runID, nodeID, attemptID, owner string, leaseUntil time.Time) (bool, error) {
	if strings.TrimSpace(owner) == "" || leaseUntil.IsZero() {
		return false, fmt.Errorf("workflow lease owner and expiration are required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin renew workflow node lease: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE workflow_node_run SET lease_until = ?, updated_at = ?
		WHERE run_id = ? AND node_id = ? AND status = ? AND lease_owner = ?`, leaseUntil.UTC().UnixMilli(), time.Now().UTC().UnixMilli(),
		strings.TrimSpace(runID), strings.TrimSpace(nodeID), string(workflows.NodeStatusRunning), strings.TrimSpace(owner))
	if err != nil {
		return false, fmt.Errorf("renew workflow node lease: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return false, nil
	}
	result, err = tx.ExecContext(ctx, `UPDATE workflow_node_attempt SET lease_until = ?, updated_at = ?
		WHERE id = ? AND run_id = ? AND node_id = ? AND status = ? AND lease_owner = ?`, leaseUntil.UTC().UnixMilli(), time.Now().UTC().UnixMilli(),
		strings.TrimSpace(attemptID), strings.TrimSpace(runID), strings.TrimSpace(nodeID), string(workflows.AttemptStatusRunning), strings.TrimSpace(owner))
	if err != nil {
		return false, fmt.Errorf("renew workflow attempt lease: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit workflow lease renewal: %w", err)
	}
	return true, nil
}

func (s *workflowStore) SetWorkflowNodeSandbox(ctx context.Context, runID, nodeID, owner, sandboxID string) (bool, error) {
	runID = strings.TrimSpace(runID)
	nodeID = strings.TrimSpace(nodeID)
	owner = strings.TrimSpace(owner)
	sandboxID = strings.TrimSpace(sandboxID)
	if runID == "" || nodeID == "" || owner == "" || sandboxID == "" {
		return false, fmt.Errorf("workflow run, node, lease owner, and sandbox ids are required")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE workflow_node_run SET sandbox_id = ?, updated_at = ?
		WHERE run_id = ? AND node_id = ? AND status = ? AND lease_owner = ?`, sandboxID, time.Now().UTC().UnixMilli(),
		runID, nodeID, string(workflows.NodeStatusRunning), owner)
	if err != nil {
		return false, fmt.Errorf("set workflow node sandbox: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read workflow node sandbox update count: %w", err)
	}
	return affected == 1, nil
}

// CompleteWorkflowNodeAttempt uses the lease owner as a CAS token and updates
// the attempt and node together. retry_wait is represented by a nonterminal
// node status and a future readyAt.
func (s *workflowStore) CompleteWorkflowNodeAttempt(
	ctx context.Context,
	attempt workflows.WorkflowNodeAttempt,
	nodeStatus workflows.NodeStatus,
	artifactRef string,
	readyAt time.Time,
) (workflows.WorkflowNodeRun, bool, error) {
	if !attempt.Status.Terminal() {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("terminal workflow attempt status is required")
	}
	if nodeStatus != workflows.NodeStatusRetryWait && !nodeStatus.Terminal() {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("terminal or retry_wait workflow node status is required")
	}
	attempt.ID = strings.TrimSpace(attempt.ID)
	attempt.RunID = strings.TrimSpace(attempt.RunID)
	attempt.NodeID = strings.TrimSpace(attempt.NodeID)
	attempt.LeaseOwner = strings.TrimSpace(attempt.LeaseOwner)
	if attempt.ID == "" || attempt.RunID == "" || attempt.NodeID == "" || attempt.LeaseOwner == "" {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("workflow attempt, run, node, and lease owner are required")
	}
	var err error
	if attempt.OutputJSON, err = normalizeWorkflowJSON(attempt.OutputJSON, "{}"); err != nil {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("invalid workflow attempt output: %w", err)
	}
	if err := validateWorkflowInlineValue("workflow attempt output", attempt.OutputJSON); err != nil {
		return workflows.WorkflowNodeRun{}, false, err
	}
	if len(attempt.RawOutput) > workflows.MaxInlineWorkflowJSONBytes {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("workflow attempt raw output exceeds SQLite inline limit of %d bytes", workflows.MaxInlineWorkflowJSONBytes)
	}
	artifactsJSON, err := marshalWorkflowArtifacts(attempt.Artifacts)
	if err != nil {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("encode workflow attempt artifacts: %w", err)
	}
	completedAt := attempt.CompletedAt
	if completedAt.IsZero() {
		completedAt = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("begin complete workflow attempt: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE workflow_node_attempt SET status = ?, output_json = ?, artifact_ref = ?, raw_output = ?, error = ?,
		output_truncated = ?, artifacts_json = ?, lease_owner = '', lease_until = 0,
		completed_at = ?, updated_at = ? WHERE id = ? AND run_id = ? AND node_id = ? AND status = ? AND lease_owner = ?`,
		string(attempt.Status), attempt.OutputJSON, strings.TrimSpace(artifactRef), attempt.RawOutput, strings.TrimSpace(attempt.Error), BoolToInt(attempt.OutputTruncated), artifactsJSON,
		completedAt.UnixMilli(), completedAt.UnixMilli(),
		attempt.ID, attempt.RunID, attempt.NodeID, string(workflows.AttemptStatusRunning), attempt.LeaseOwner)
	if err != nil {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("complete workflow attempt: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return workflows.WorkflowNodeRun{}, false, nil
	}
	nodeCompletedAt := int64(0)
	readyAtMillis := unixMilliOrZero(readyAt)
	if nodeStatus.Terminal() {
		nodeCompletedAt = completedAt.UnixMilli()
		readyAtMillis = 0
	}
	result, err = tx.ExecContext(ctx, `UPDATE workflow_node_run SET status = ?, output_json = ?, raw_output = ?, error = ?, artifact_ref = ?, artifacts_json = ?,
		ready_at = ?, lease_owner = '', lease_until = 0, completed_at = ?, updated_at = ?
		WHERE run_id = ? AND node_id = ? AND status = ? AND lease_owner = ?`, string(nodeStatus), attempt.OutputJSON, attempt.RawOutput,
		strings.TrimSpace(attempt.Error), strings.TrimSpace(artifactRef), artifactsJSON, readyAtMillis, nodeCompletedAt, completedAt.UnixMilli(),
		attempt.RunID, attempt.NodeID, string(workflows.NodeStatusRunning), attempt.LeaseOwner)
	if err != nil {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("complete workflow node: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return workflows.WorkflowNodeRun{}, false, nil
	}
	if nodeStatus.Terminal() {
		failedIncrement := 0
		if nodeStatus == workflows.NodeStatusFailed {
			failedIncrement = 1
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflow_run SET completed_node_count = completed_node_count + 1,
			failed_node_count = failed_node_count + ?, updated_at = ? WHERE id = ?`, failedIncrement, completedAt.UnixMilli(), attempt.RunID); err != nil {
			return workflows.WorkflowNodeRun{}, false, fmt.Errorf("update workflow run node counts: %w", err)
		}
	}
	eventType := nodeRunEventType(nodeStatus)
	if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{
		RunID: attempt.RunID, Type: eventType, NodeID: attempt.NodeID, AttemptID: attempt.ID, NodeStatus: nodeStatus, PayloadJSON: "{}", CreatedAt: completedAt,
	}); err != nil {
		return workflows.WorkflowNodeRun{}, false, err
	}
	node, err := scanWorkflowNodeRun(tx.QueryRowContext(ctx, selectWorkflowNodeRunSQL()+` WHERE run_id = ? AND node_id = ?`, attempt.RunID, attempt.NodeID).Scan)
	if err != nil {
		return workflows.WorkflowNodeRun{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return workflows.WorkflowNodeRun{}, false, fmt.Errorf("commit workflow attempt completion: %w", err)
	}
	return node, true, nil
}

func (s *workflowStore) SetWorkflowNodeTerminal(ctx context.Context, runID, nodeID string, expected, status workflows.NodeStatus, errorText string, completedAt time.Time) (bool, error) {
	if !status.Terminal() || !expected.Valid() {
		return false, fmt.Errorf("valid expected and terminal workflow node statuses are required")
	}
	if completedAt.IsZero() {
		completedAt = time.Now().UTC()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin terminal workflow node update: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE workflow_node_run SET status = ?, error = ?, lease_owner = '', lease_until = 0,
		completed_at = ?, updated_at = ? WHERE run_id = ? AND node_id = ? AND status = ?`, string(status), strings.TrimSpace(errorText),
		completedAt.UnixMilli(), completedAt.UnixMilli(), strings.TrimSpace(runID), strings.TrimSpace(nodeID), string(expected))
	if err != nil {
		return false, fmt.Errorf("set terminal workflow node: %w", err)
	}
	affected, _ := result.RowsAffected()
	if affected == 1 {
		failedIncrement := 0
		if status == workflows.NodeStatusFailed {
			failedIncrement = 1
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflow_run SET completed_node_count = completed_node_count + 1,
			failed_node_count = failed_node_count + ?, updated_at = ? WHERE id = ?`, failedIncrement, completedAt.UnixMilli(), strings.TrimSpace(runID)); err != nil {
			return false, fmt.Errorf("update workflow run node counts: %w", err)
		}
		if _, err := appendWorkflowRunEventTx(ctx, tx, workflows.WorkflowRunEvent{RunID: runID, Type: nodeRunEventType(status), NodeID: nodeID, NodeStatus: status, PayloadJSON: "{}", CreatedAt: completedAt}); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit terminal workflow node update: %w", err)
	}
	return affected == 1, nil
}

func (s *workflowStore) GetWorkflowNodeAttempt(ctx context.Context, attemptID string) (workflows.WorkflowNodeAttempt, error) {
	item, err := scanWorkflowNodeAttempt(s.db.QueryRowContext(ctx, selectWorkflowNodeAttemptSQL()+` WHERE id = ?`, strings.TrimSpace(attemptID)).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workflows.WorkflowNodeAttempt{}, domain.ResourceError(domain.ErrNotFound, "workflow node attempt", attemptID, "workflow node attempt not found", err)
		}
		return workflows.WorkflowNodeAttempt{}, err
	}
	return item, nil
}

func (s *workflowStore) ListWorkflowNodeAttempts(ctx context.Context, runID, nodeID string) ([]workflows.WorkflowNodeAttempt, error) {
	rows, err := s.db.QueryContext(ctx, selectWorkflowNodeAttemptSQL()+` WHERE run_id = ? AND node_id = ? ORDER BY number ASC`,
		strings.TrimSpace(runID), strings.TrimSpace(nodeID))
	if err != nil {
		return nil, fmt.Errorf("query workflow node attempts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanWorkflowNodeAttempts(rows)
}

func (s *workflowStore) ListExpiredWorkflowNodeAttempts(ctx context.Context, now time.Time, limit int) ([]workflows.WorkflowNodeAttempt, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, selectWorkflowNodeAttemptSQL()+` WHERE status = ? AND lease_until > 0 AND lease_until <= ?
		ORDER BY lease_until ASC, run_id ASC, node_id ASC LIMIT ?`, string(workflows.AttemptStatusRunning), now.UTC().UnixMilli(), limit)
	if err != nil {
		return nil, fmt.Errorf("query expired workflow attempts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanWorkflowNodeAttempts(rows)
}

func (s *workflowStore) AppendWorkflowRunEvent(ctx context.Context, event workflows.WorkflowRunEvent) (workflows.WorkflowRunEvent, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return workflows.WorkflowRunEvent{}, fmt.Errorf("begin append workflow run event: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	event, err = appendWorkflowRunEventTx(ctx, tx, event)
	if err != nil {
		return workflows.WorkflowRunEvent{}, err
	}
	if err := tx.Commit(); err != nil {
		return workflows.WorkflowRunEvent{}, fmt.Errorf("commit workflow run event: %w", err)
	}
	return event, nil
}

func (s *workflowStore) ListWorkflowRunEvents(ctx context.Context, runID string, afterSequence int64, limit int) ([]workflows.WorkflowRunEvent, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, run_id, sequence, type, node_id, attempt_id, run_status, node_status, payload_json, created_at
		FROM workflow_run_event WHERE run_id = ? AND sequence > ? ORDER BY sequence ASC LIMIT ?`, strings.TrimSpace(runID), afterSequence, limit)
	if err != nil {
		return nil, fmt.Errorf("query workflow run events: %w", err)
	}
	defer func() { _ = rows.Close() }()
	items := make([]workflows.WorkflowRunEvent, 0)
	for rows.Next() {
		var item workflows.WorkflowRunEvent
		var eventType string
		var runStatus, nodeStatus string
		var createdAt int64
		if err := rows.Scan(&item.ID, &item.RunID, &item.Sequence, &eventType, &item.NodeID, &item.AttemptID,
			&runStatus, &nodeStatus, &item.PayloadJSON, &createdAt); err != nil {
			return nil, fmt.Errorf("scan workflow run event: %w", err)
		}
		item.Type = workflows.RunEventType(eventType)
		item.RunStatus = workflows.RunStatus(runStatus)
		item.NodeStatus = workflows.NodeStatus(nodeStatus)
		item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow run events: %w", err)
	}
	return items, nil
}

func appendWorkflowRunEventTx(ctx context.Context, tx *sql.Tx, event workflows.WorkflowRunEvent) (workflows.WorkflowRunEvent, error) {
	event.RunID = strings.TrimSpace(event.RunID)
	event.NodeID = strings.TrimSpace(event.NodeID)
	event.AttemptID = strings.TrimSpace(event.AttemptID)
	if event.RunID == "" || strings.TrimSpace(string(event.Type)) == "" {
		return workflows.WorkflowRunEvent{}, fmt.Errorf("workflow run event requires run id and type")
	}
	var err error
	if event.PayloadJSON, err = normalizeWorkflowJSON(event.PayloadJSON, "{}"); err != nil {
		return workflows.WorkflowRunEvent{}, fmt.Errorf("invalid workflow run event payload: %w", err)
	}
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now().UTC()
	}
	if strings.TrimSpace(event.ID) == "" {
		event.ID = uuid.NewString()
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(sequence), 0) + 1 FROM workflow_run_event WHERE run_id = ?`, event.RunID).Scan(&event.Sequence); err != nil {
		return workflows.WorkflowRunEvent{}, fmt.Errorf("allocate workflow run event sequence: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_run_event(id, run_id, sequence, type, node_id, attempt_id, run_status, node_status, payload_json, created_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, event.ID, event.RunID, event.Sequence, string(event.Type), event.NodeID, event.AttemptID,
		string(event.RunStatus), string(event.NodeStatus), event.PayloadJSON, event.CreatedAt.UnixMilli()); err != nil {
		return workflows.WorkflowRunEvent{}, fmt.Errorf("insert workflow run event: %w", err)
	}
	return event, nil
}

type workflowRunQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func findWorkflowRunByClientRequestTx(ctx context.Context, queryer workflowRunQueryer, workflowID, clientRequestID string) (workflows.WorkflowRun, bool, error) {
	if workflowID == "" || clientRequestID == "" {
		return workflows.WorkflowRun{}, false, nil
	}
	item, err := scanWorkflowRun(queryer.QueryRowContext(ctx, selectWorkflowRunSQL()+` WHERE workflow_id = ? AND client_request_id = ?`, workflowID, clientRequestID).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return workflows.WorkflowRun{}, false, nil
	}
	if err != nil {
		return workflows.WorkflowRun{}, false, err
	}
	return item, true, nil
}

func selectWorkflowRunSQL() string {
	return `SELECT id, workflow_id, workflow_name, revision, spec_hash, trigger_id, trigger_node_id, client_request_id,
		input_json, input_artifact_ref, output_json, output_artifact_ref, frozen_agents_json,
		status, error, artifacts_dir, correlation_id, parent_event_id, parent_run_id, event_chain_depth, concurrency_policy, max_parallel_nodes,
		total_node_count, completed_node_count, failed_node_count, cancel_reason,
		created_at, started_at, completed_at, updated_at, cancel_requested_at
		FROM workflow_run`
}

func scanWorkflowRun(scan func(...any) error) (workflows.WorkflowRun, error) {
	var item workflows.WorkflowRun
	var status string
	var createdAt, startedAt, completedAt, updatedAt, cancelRequestedAt int64
	if err := scan(&item.ID, &item.WorkflowID, &item.WorkflowName, &item.Revision, &item.SpecHash, &item.TriggerID, &item.TriggerNodeID, &item.ClientRequestID,
		&item.InputJSON, &item.InputArtifactRef, &item.OutputJSON, &item.OutputArtifactRef, &item.FrozenAgentsJSON, &status, &item.Error, &item.ArtifactsDir, &item.CorrelationID,
		&item.ParentEventID, &item.ParentRunID, &item.EventChainDepth, &item.ConcurrencyPolicy, &item.MaxParallelNodes, &item.TotalNodeCount, &item.CompletedNodeCount,
		&item.FailedNodeCount, &item.CancelReason, &createdAt, &startedAt, &completedAt, &updatedAt, &cancelRequestedAt); err != nil {
		return workflows.WorkflowRun{}, fmt.Errorf("scan workflow run: %w", err)
	}
	item.Status = workflows.RunStatus(status)
	item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	item.StartedAt = storeutil.ParseStoredUnixTimeAuto(startedAt)
	item.CompletedAt = storeutil.ParseStoredUnixTimeAuto(completedAt)
	item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	item.CancelRequestedAt = storeutil.ParseStoredUnixTimeAuto(cancelRequestedAt)
	return item, nil
}

func selectWorkflowNodeRunSQL() string {
	return `SELECT run_id, workflow_id, revision, node_id, node_name, node_type, status, input_json, input_artifact_ref, output_json, raw_output,
		error, artifact_ref, artifacts_json, attempt_count, max_attempts, sandbox_id, sandbox_group,
		lease_owner, lease_until, ready_at, created_at, started_at, completed_at, updated_at FROM workflow_node_run`
}

func scanWorkflowNodeRun(scan func(...any) error) (workflows.WorkflowNodeRun, error) {
	var item workflows.WorkflowNodeRun
	var nodeType, status, artifactsJSON string
	var leaseUntil, readyAt, createdAt, startedAt, completedAt, updatedAt int64
	if err := scan(&item.RunID, &item.WorkflowID, &item.Revision, &item.NodeID, &item.NodeName, &nodeType, &status,
		&item.InputJSON, &item.InputArtifactRef, &item.OutputJSON, &item.RawOutput, &item.Error, &item.ArtifactRef, &artifactsJSON,
		&item.AttemptCount, &item.MaxAttempts, &item.SandboxID, &item.SandboxGroup, &item.LeaseOwner, &leaseUntil, &readyAt,
		&createdAt, &startedAt, &completedAt, &updatedAt); err != nil {
		return workflows.WorkflowNodeRun{}, fmt.Errorf("scan workflow node run: %w", err)
	}
	item.Status = workflows.NodeStatus(status)
	item.NodeType = workflows.NodeType(nodeType)
	if err := json.Unmarshal([]byte(artifactsJSON), &item.Artifacts); err != nil {
		return workflows.WorkflowNodeRun{}, fmt.Errorf("decode workflow node artifacts: %w", err)
	}
	item.LeaseUntil = storeutil.ParseStoredUnixTimeAuto(leaseUntil)
	item.ReadyAt = storeutil.ParseStoredUnixTimeAuto(readyAt)
	item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	item.StartedAt = storeutil.ParseStoredUnixTimeAuto(startedAt)
	item.CompletedAt = storeutil.ParseStoredUnixTimeAuto(completedAt)
	item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	return item, nil
}

func selectWorkflowNodeAttemptSQL() string {
	return `SELECT id, run_id, node_id, execution_id, idempotency_key, number, status, input_json, input_artifact_ref, output_json, artifact_ref, raw_output,
		error, output_truncated, artifacts_json, lease_owner, lease_until, created_at, started_at, completed_at, updated_at FROM workflow_node_attempt`
}

func scanWorkflowNodeAttempt(scan func(...any) error) (workflows.WorkflowNodeAttempt, error) {
	var item workflows.WorkflowNodeAttempt
	var status, artifactsJSON string
	var outputTruncated int
	var leaseUntil, createdAt, startedAt, completedAt, updatedAt int64
	if err := scan(&item.ID, &item.RunID, &item.NodeID, &item.ExecutionID, &item.IdempotencyKey, &item.Number, &status,
		&item.InputJSON, &item.InputArtifactRef, &item.OutputJSON, &item.ArtifactRef, &item.RawOutput, &item.Error, &outputTruncated, &artifactsJSON, &item.LeaseOwner,
		&leaseUntil, &createdAt, &startedAt, &completedAt, &updatedAt); err != nil {
		return workflows.WorkflowNodeAttempt{}, fmt.Errorf("scan workflow node attempt: %w", err)
	}
	item.Status = workflows.AttemptStatus(status)
	item.OutputTruncated = outputTruncated != 0
	if err := json.Unmarshal([]byte(artifactsJSON), &item.Artifacts); err != nil {
		return workflows.WorkflowNodeAttempt{}, fmt.Errorf("decode workflow attempt artifacts: %w", err)
	}
	item.LeaseUntil = storeutil.ParseStoredUnixTimeAuto(leaseUntil)
	item.CreatedAt = storeutil.ParseStoredUnixTimeAuto(createdAt)
	item.StartedAt = storeutil.ParseStoredUnixTimeAuto(startedAt)
	item.CompletedAt = storeutil.ParseStoredUnixTimeAuto(completedAt)
	item.UpdatedAt = storeutil.ParseStoredUnixTimeAuto(updatedAt)
	return item, nil
}

func scanWorkflowNodeAttempts(rows *sql.Rows) ([]workflows.WorkflowNodeAttempt, error) {
	items := make([]workflows.WorkflowNodeAttempt, 0)
	for rows.Next() {
		item, err := scanWorkflowNodeAttempt(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow node attempts: %w", err)
	}
	return items, nil
}

func nodeRunEventType(status workflows.NodeStatus) workflows.RunEventType {
	switch status {
	case workflows.NodeStatusRetryWait:
		return workflows.RunEventNodeRetryScheduled
	case workflows.NodeStatusSucceeded:
		return workflows.RunEventNodeSucceeded
	case workflows.NodeStatusFailed:
		return workflows.RunEventNodeFailed
	case workflows.NodeStatusSkipped:
		return workflows.RunEventNodeSkipped
	case workflows.NodeStatusCanceled:
		return workflows.RunEventNodeCanceled
	default:
		return workflows.RunEventType("node." + string(status))
	}
}

func workflowRunNotFoundError(runID string, cause error) error {
	return domain.ResourceError(domain.ErrNotFound, "workflow run", runID, fmt.Sprintf("workflow run %s not found", runID), cause)
}

func marshalWorkflowArtifacts(artifacts []workflows.WorkflowArtifact) (string, error) {
	if artifacts == nil {
		artifacts = []workflows.WorkflowArtifact{}
	}
	encoded, err := json.Marshal(artifacts)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func validateWorkflowInlineValue(name, value string) error {
	if len(value) <= workflows.MaxInlineWorkflowJSONBytes {
		return nil
	}
	return fmt.Errorf("%s exceeds SQLite inline limit of %d bytes", name, workflows.MaxInlineWorkflowJSONBytes)
}
