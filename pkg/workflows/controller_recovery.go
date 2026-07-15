package workflows

import (
	"context"
	"fmt"
	"time"
)

func (c *Controller) Recover(ctx context.Context) error {
	if c == nil || c.store == nil {
		return fmt.Errorf("workflow controller is unavailable")
	}
	for {
		attempts, err := c.store.ListExpiredWorkflowNodeAttempts(ctx, time.Now().UTC(), c.config.RecoveryBatchSize)
		if err != nil {
			return err
		}
		for _, attempt := range attempts {
			if err := c.recoverAttempt(ctx, attempt); err != nil {
				return err
			}
		}
		if len(attempts) < c.config.RecoveryBatchSize {
			break
		}
	}
	for _, status := range []RunStatus{RunStatusQueued, RunStatusRunning, RunStatusCanceling} {
		pending := make([]WorkflowRun, 0)
		for offset := 0; ; offset += 500 {
			runs, err := c.store.ListWorkflowRuns(ctx, "", status, 500, offset)
			if err != nil {
				return err
			}
			pending = append(pending, runs...)
			if len(runs) < 500 {
				break
			}
		}
		for _, run := range pending {
			if err := c.reconcileRun(ctx, run.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Controller) recoverAttempt(ctx context.Context, attempt WorkflowNodeAttempt) error {
	run, err := c.store.GetWorkflowRun(ctx, attempt.RunID)
	if err != nil {
		return err
	}
	revision, err := c.store.GetWorkflowRevision(ctx, run.WorkflowID, run.Revision)
	if err != nil {
		return err
	}
	spec, err := DecodeWorkflowSpec(revision.SpecJSON)
	if err != nil {
		return err
	}
	node, ok := workflowNodeByID(spec, attempt.NodeID)
	if !ok {
		return fmt.Errorf("workflow node %s is missing from revision", attempt.NodeID)
	}
	definition, known := c.catalog.Lookup(node.Type, node.Version)
	sideEffect := !known || definition.SideEffect
	nodeStatus := NodeStatusFailed
	readyAt := time.Time{}
	attempt.Status = AttemptStatusInterrupted
	attempt.Error = "daemon interrupted workflow node execution"
	if run.Status == RunStatusCanceling || run.Status.Terminal() {
		attempt.Status = AttemptStatusCanceled
		nodeStatus = NodeStatusCanceled
		attempt.Error = "workflow cancellation interrupted node execution"
	} else if sideEffect {
		attempt.Status = AttemptStatusUnknown
		nodeStatus = NodeStatusFailed
		attempt.Error = "daemon interrupted a side-effecting node; external outcome is unknown and the node was not retried automatically"
	} else if attempt.Number < node.Retry.MaxAttempts {
		nodeStatus = NodeStatusRetryWait
		readyAt = time.Now().UTC().Add(workflowRetryBackoff(node.Retry, attempt.Number))
	}
	attempt.OutputJSON = "{}"
	attempt.CompletedAt = time.Now().UTC()
	_, completed, err := c.store.CompleteWorkflowNodeAttempt(ctx, attempt, nodeStatus, "", readyAt)
	if err != nil {
		return err
	}
	if !completed {
		return nil
	}
	_, _ = c.store.AppendWorkflowRunEvent(ctx, WorkflowRunEvent{
		RunID: attempt.RunID, Type: RunEventAttemptInterrupted, NodeID: attempt.NodeID, AttemptID: attempt.ID,
		NodeStatus: nodeStatus, PayloadJSON: mustWorkflowJSON(map[string]any{"attempt_status": string(attempt.Status), "error": attempt.Error}), CreatedAt: attempt.CompletedAt,
	})
	c.notify(run.ID)
	return c.reconcileRun(ctx, run.ID)
}
