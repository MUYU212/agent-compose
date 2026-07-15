package configstore

import (
	"context"
	"database/sql"
	"fmt"
)

// workflowStore owns workflow definitions, immutable revisions, trigger
// projections, and durable execution state.
type workflowStore struct {
	db *sql.DB
}

func (s *workflowStore) ensureWorkflowSchema(ctx context.Context) error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS workflow (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			description TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			current_revision INTEGER NOT NULL DEFAULT 0,
			draft_version INTEGER NOT NULL DEFAULT 0,
			spec_hash TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL,
			removed_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_list ON workflow(removed_at, updated_at DESC, id);`,
		`CREATE TABLE IF NOT EXISTS workflow_draft (
			workflow_id TEXT PRIMARY KEY,
			version INTEGER NOT NULL,
			spec_hash TEXT NOT NULL,
			spec_json TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL,
			FOREIGN KEY(workflow_id) REFERENCES workflow(id) ON DELETE CASCADE
		);`,
		`CREATE TABLE IF NOT EXISTS workflow_revision (
			workflow_id TEXT NOT NULL,
			revision INTEGER NOT NULL,
			spec_hash TEXT NOT NULL,
			spec_json TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY(workflow_id, revision),
			FOREIGN KEY(workflow_id) REFERENCES workflow(id) ON DELETE CASCADE
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_revision_hash ON workflow_revision(workflow_id, spec_hash);`,
		`CREATE TABLE IF NOT EXISTS workflow_trigger (
			workflow_id TEXT NOT NULL,
			revision INTEGER NOT NULL,
			trigger_id TEXT NOT NULL,
			node_id TEXT NOT NULL,
			name TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL,
			enabled INTEGER NOT NULL DEFAULT 1,
			config_json TEXT NOT NULL DEFAULT '{}',
			start_sequence INTEGER NOT NULL DEFAULT 0,
			next_fire_at INTEGER NOT NULL DEFAULT 0,
			last_fired_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY(workflow_id, trigger_id),
			FOREIGN KEY(workflow_id, revision) REFERENCES workflow_revision(workflow_id, revision) ON DELETE CASCADE
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_trigger_schedule ON workflow_trigger(enabled, kind, next_fire_at, workflow_id);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_trigger_event ON workflow_trigger(enabled, kind, start_sequence, workflow_id);`,
		`CREATE TABLE IF NOT EXISTS workflow_run (
			id TEXT PRIMARY KEY,
			workflow_id TEXT NOT NULL,
			workflow_name TEXT NOT NULL DEFAULT '',
			revision INTEGER NOT NULL,
			spec_hash TEXT NOT NULL,
			trigger_id TEXT NOT NULL DEFAULT '',
			trigger_node_id TEXT NOT NULL DEFAULT '',
			client_request_id TEXT NOT NULL DEFAULT '',
			input_json TEXT NOT NULL DEFAULT '{}',
			input_artifact_ref TEXT NOT NULL DEFAULT '',
			output_json TEXT NOT NULL DEFAULT '{}',
			output_artifact_ref TEXT NOT NULL DEFAULT '',
			frozen_agents_json TEXT NOT NULL DEFAULT '{}',
			status TEXT NOT NULL,
			error TEXT NOT NULL DEFAULT '',
			artifacts_dir TEXT NOT NULL DEFAULT '',
			correlation_id TEXT NOT NULL DEFAULT '',
			parent_event_id TEXT NOT NULL DEFAULT '',
			parent_run_id TEXT NOT NULL DEFAULT '',
			event_chain_depth INTEGER NOT NULL DEFAULT 0,
			concurrency_policy TEXT NOT NULL DEFAULT 'serial',
			max_parallel_nodes INTEGER NOT NULL DEFAULT 4,
			total_node_count INTEGER NOT NULL DEFAULT 0,
			completed_node_count INTEGER NOT NULL DEFAULT 0,
			failed_node_count INTEGER NOT NULL DEFAULT 0,
			cancel_reason TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			started_at INTEGER NOT NULL DEFAULT 0,
			completed_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL,
			cancel_requested_at INTEGER NOT NULL DEFAULT 0,
			FOREIGN KEY(workflow_id, revision) REFERENCES workflow_revision(workflow_id, revision)
		);`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_run_client_request ON workflow_run(workflow_id, client_request_id) WHERE client_request_id != '';`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_run_list ON workflow_run(workflow_id, created_at DESC, id);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_run_status ON workflow_run(status, updated_at, id);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_run_parent ON workflow_run(parent_run_id, created_at);`,
		`CREATE TABLE IF NOT EXISTS workflow_node_run (
			run_id TEXT NOT NULL,
			workflow_id TEXT NOT NULL,
			revision INTEGER NOT NULL,
			node_id TEXT NOT NULL,
			node_name TEXT NOT NULL DEFAULT '',
			node_type TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			input_json TEXT NOT NULL DEFAULT '{}',
			input_artifact_ref TEXT NOT NULL DEFAULT '',
			output_json TEXT NOT NULL DEFAULT '{}',
			raw_output TEXT NOT NULL DEFAULT '',
			error TEXT NOT NULL DEFAULT '',
			artifact_ref TEXT NOT NULL DEFAULT '',
			artifacts_json TEXT NOT NULL DEFAULT '[]',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 0,
			sandbox_id TEXT NOT NULL DEFAULT '',
			sandbox_group TEXT NOT NULL DEFAULT '',
			ready_at INTEGER NOT NULL DEFAULT 0,
			lease_owner TEXT NOT NULL DEFAULT '',
			lease_until INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			started_at INTEGER NOT NULL DEFAULT 0,
			completed_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY(run_id, node_id),
			FOREIGN KEY(run_id) REFERENCES workflow_run(id) ON DELETE CASCADE
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_node_claim ON workflow_node_run(status, ready_at, lease_until, run_id, node_id);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_node_run_status ON workflow_node_run(run_id, status, node_id);`,
		`CREATE TABLE IF NOT EXISTS workflow_node_attempt (
			id TEXT PRIMARY KEY,
			run_id TEXT NOT NULL,
			node_id TEXT NOT NULL,
			execution_id TEXT NOT NULL,
			idempotency_key TEXT NOT NULL DEFAULT '',
			number INTEGER NOT NULL,
			status TEXT NOT NULL,
			input_json TEXT NOT NULL DEFAULT '{}',
			input_artifact_ref TEXT NOT NULL DEFAULT '',
			output_json TEXT NOT NULL DEFAULT '{}',
			artifact_ref TEXT NOT NULL DEFAULT '',
			raw_output TEXT NOT NULL DEFAULT '',
			error TEXT NOT NULL DEFAULT '',
			output_truncated INTEGER NOT NULL DEFAULT 0,
			artifacts_json TEXT NOT NULL DEFAULT '[]',
			lease_owner TEXT NOT NULL DEFAULT '',
			lease_until INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			started_at INTEGER NOT NULL DEFAULT 0,
			completed_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL,
			UNIQUE(run_id, node_id, number),
			UNIQUE(execution_id),
			FOREIGN KEY(run_id, node_id) REFERENCES workflow_node_run(run_id, node_id) ON DELETE CASCADE
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_attempt_lease ON workflow_node_attempt(status, lease_until, run_id, node_id);`,
		`CREATE TABLE IF NOT EXISTS workflow_run_event (
			id TEXT NOT NULL UNIQUE,
			run_id TEXT NOT NULL,
			sequence INTEGER NOT NULL,
			type TEXT NOT NULL,
			node_id TEXT NOT NULL DEFAULT '',
			attempt_id TEXT NOT NULL DEFAULT '',
			run_status TEXT NOT NULL DEFAULT '',
			node_status TEXT NOT NULL DEFAULT '',
			payload_json TEXT NOT NULL DEFAULT '{}',
			created_at INTEGER NOT NULL,
			PRIMARY KEY(run_id, sequence),
			FOREIGN KEY(run_id) REFERENCES workflow_run(id) ON DELETE CASCADE
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_run_event_stream ON workflow_run_event(run_id, sequence);`,
		`CREATE TABLE IF NOT EXISTS workflow_sandbox_binding (
			run_id TEXT NOT NULL,
			group_id TEXT NOT NULL,
			sandbox_id TEXT NOT NULL,
			ownership TEXT NOT NULL DEFAULT 'workflow',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY(run_id, group_id),
			FOREIGN KEY(run_id) REFERENCES workflow_run(id) ON DELETE CASCADE
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_sandbox_id ON workflow_sandbox_binding(sandbox_id, updated_at);`,
		`CREATE TABLE IF NOT EXISTS workflow_event_delivery (
			event_id TEXT NOT NULL,
			workflow_id TEXT NOT NULL,
			revision INTEGER NOT NULL,
			trigger_node_id TEXT NOT NULL,
			run_id TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			error TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY(event_id, workflow_id, revision, trigger_node_id),
			FOREIGN KEY(workflow_id, revision) REFERENCES workflow_revision(workflow_id, revision)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_event_delivery_run ON workflow_event_delivery(run_id);`,
		`CREATE INDEX IF NOT EXISTS idx_workflow_event_delivery_status ON workflow_event_delivery(status, updated_at);`,
		`CREATE TABLE IF NOT EXISTS workflow_event_cursor (
			name TEXT PRIMARY KEY,
			last_sequence INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL
		);`,
	}
	for _, statement := range statements {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create workflow schema: %w", err)
		}
	}
	for table, columns := range map[string]map[string]string{
		"workflow_run": {
			"concurrency_policy":  "TEXT NOT NULL DEFAULT 'serial'",
			"input_artifact_ref":  "TEXT NOT NULL DEFAULT ''",
			"max_parallel_nodes":  "INTEGER NOT NULL DEFAULT 4",
			"output_artifact_ref": "TEXT NOT NULL DEFAULT ''",
		},
		"workflow_node_run": {
			"input_artifact_ref": "TEXT NOT NULL DEFAULT ''",
			"sandbox_group":      "TEXT NOT NULL DEFAULT ''",
		},
		"workflow_node_attempt": {
			"artifact_ref":       "TEXT NOT NULL DEFAULT ''",
			"input_artifact_ref": "TEXT NOT NULL DEFAULT ''",
		},
	} {
		for column, definition := range columns {
			if err := ensureColumn(ctx, s.db, table, column, definition); err != nil {
				return fmt.Errorf("ensure %s.%s: %w", table, column, err)
			}
		}
	}
	return nil
}

func (s *workflowStore) EnsureWorkflowSchema(ctx context.Context) error {
	return s.ensureWorkflowSchema(ctx)
}
