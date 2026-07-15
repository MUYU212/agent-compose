package workflows

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

func (c *Controller) ProcessOnce(ctx context.Context, owners ...string) (bool, error) {
	if c == nil || c.store == nil {
		return false, fmt.Errorf("workflow controller is unavailable")
	}
	owner := "workflow-worker-local"
	if len(owners) > 0 && strings.TrimSpace(owners[0]) != "" {
		owner = strings.TrimSpace(owners[0])
	}
	now := time.Now().UTC()
	nodeRun, attempt, claimed, err := c.store.ClaimReadyWorkflowNode(ctx, owner, now, now.Add(c.config.LeaseDuration))
	if err != nil || !claimed {
		return false, err
	}
	if err := c.executeClaimedNode(ctx, nodeRun, attempt); err != nil {
		return true, err
	}
	return true, nil
}

func (c *Controller) executeClaimedNode(ctx context.Context, nodeRun WorkflowNodeRun, attempt WorkflowNodeAttempt) error {
	run, err := c.store.GetWorkflowRun(ctx, nodeRun.RunID)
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
	node, ok := workflowNodeByID(spec, nodeRun.NodeID)
	if !ok {
		return fmt.Errorf("workflow node %s is missing from revision", nodeRun.NodeID)
	}
	executor, ok := c.executors.Lookup(node.Type, node.Version)
	if !ok {
		return c.completeExecutorSetupFailure(ctx, run, node, attempt, fmt.Errorf("workflow executor %s@%s is not registered", node.Type, node.Version))
	}
	input, err := c.artifacts.LoadJSONValue(ctx, nodeRun.InputJSON, nodeRun.InputArtifactRef)
	if err != nil {
		return c.completeExecutorSetupFailure(ctx, run, node, attempt, err)
	}
	config, err := DecodeNodeConfig(node)
	if err != nil {
		return c.completeExecutorSetupFailure(ctx, run, node, attempt, err)
	}
	expressionContext, err := c.expressionContext(ctx, run, spec)
	if err != nil {
		return c.completeExecutorSetupFailure(ctx, run, node, attempt, err)
	}
	executionCtx := ctx
	var cancel context.CancelFunc
	if node.TimeoutMs > 0 {
		executionCtx, cancel = context.WithTimeout(ctx, time.Duration(node.TimeoutMs)*time.Millisecond)
	} else {
		executionCtx, cancel = context.WithCancel(ctx)
	}
	c.registerAttempt(attempt.ID, run.ID, cancel)
	leaseDone := make(chan struct{})
	leaseErrors := make(chan error, 1)
	go c.renewLease(executionCtx, nodeRun, attempt, cancel, leaseDone, leaseErrors)
	result, executeErr := executor.Execute(executionCtx, NodeExecutionRequest{
		Run: run, Node: node, Attempt: attempt, Input: input, Config: config,
		ExecutionID: attempt.ExecutionID, IdempotencyKey: attempt.IdempotencyKey,
		ArtifactDir: c.artifacts.RunDir(run.ID), ExpressionContext: expressionContext,
	})
	executionContextErr := executionCtx.Err()
	close(leaseDone)
	cancel()
	c.unregisterAttempt(attempt.ID)
	var leaseFailure error
	select {
	case leaseErr := <-leaseErrors:
		leaseFailure = leaseErr
		if executeErr == nil {
			executeErr = leaseErr
		}
	default:
	}
	stored, persistErr := c.artifacts.PersistNodeOutput(context.WithoutCancel(ctx), run.ID, node.ID, attempt.ID, result.Output, result.RawOutput, result.Artifacts)
	if persistErr != nil && executeErr == nil {
		executeErr = persistErr
	}
	if persistErr == nil {
		attempt.OutputJSON = stored.OutputJSON
		attempt.ArtifactRef = stored.ArtifactRef
		attempt.RawOutput = stored.RawOutput
		attempt.Artifacts = stored.Artifacts
		attempt.OutputTruncated = stored.OutputTruncated
	}
	if result.SandboxID != "" {
		_, _ = c.store.SetWorkflowNodeSandbox(context.WithoutCancel(ctx), run.ID, node.ID, attempt.LeaseOwner, result.SandboxID)
	}
	currentRun, getErr := c.store.GetWorkflowRun(context.WithoutCancel(ctx), run.ID)
	if getErr != nil {
		return getErr
	}
	// A daemon/root-context shutdown deliberately leaves the claimed attempt in
	// running state. The next daemon decides whether it is safe to retry after
	// the lease expires; completing it as canceled here would hide an unknown
	// side effect and could incorrectly make the run succeed.
	if currentRun.Status != RunStatusCanceling && errors.Is(executionContextErr, context.Canceled) && ctx.Err() != nil {
		return ctx.Err()
	}
	if leaseFailure != nil {
		return leaseFailure
	}
	nodeStatus := NodeStatusSucceeded
	attempt.Status = AttemptStatusSucceeded
	readyAt := time.Time{}
	if currentRun.Status == RunStatusCanceling || errors.Is(executionContextErr, context.Canceled) && !errors.Is(executionContextErr, context.DeadlineExceeded) {
		nodeStatus = NodeStatusCanceled
		attempt.Status = AttemptStatusCanceled
		attempt.Error = firstNonEmptyError(executeErr, context.Canceled)
	} else if executeErr != nil {
		attempt.Status = AttemptStatusFailed
		attempt.Error = executeErr.Error()
		if attempt.Number < node.Retry.MaxAttempts {
			nodeStatus = NodeStatusRetryWait
			readyAt = time.Now().UTC().Add(workflowRetryBackoff(node.Retry, attempt.Number))
		} else {
			nodeStatus = NodeStatusFailed
		}
	}
	attempt.CompletedAt = time.Now().UTC()
	_, completed, err := c.store.CompleteWorkflowNodeAttempt(context.WithoutCancel(ctx), attempt, nodeStatus, stored.ArtifactRef, readyAt)
	if err != nil {
		return err
	}
	if !completed {
		return fmt.Errorf("workflow attempt %s lost its lease before completion", attempt.ID)
	}
	c.notify(run.ID)
	return c.reconcileRun(context.WithoutCancel(ctx), run.ID)
}

func (c *Controller) completeExecutorSetupFailure(ctx context.Context, run WorkflowRun, node NodeSpec, attempt WorkflowNodeAttempt, setupErr error) error {
	attempt.Status = AttemptStatusFailed
	attempt.Error = setupErr.Error()
	attempt.OutputJSON = "{}"
	attempt.CompletedAt = time.Now().UTC()
	nodeStatus := NodeStatusFailed
	readyAt := time.Time{}
	if attempt.Number < node.Retry.MaxAttempts {
		nodeStatus = NodeStatusRetryWait
		readyAt = attempt.CompletedAt.Add(workflowRetryBackoff(node.Retry, attempt.Number))
	}
	_, completed, err := c.store.CompleteWorkflowNodeAttempt(context.WithoutCancel(ctx), attempt, nodeStatus, "", readyAt)
	if err != nil {
		return err
	}
	if !completed {
		return fmt.Errorf("workflow attempt %s lost its lease before setup failure was stored", attempt.ID)
	}
	c.notify(run.ID)
	return c.reconcileRun(context.WithoutCancel(ctx), run.ID)
}

func (c *Controller) renewLease(ctx context.Context, node WorkflowNodeRun, attempt WorkflowNodeAttempt, cancel context.CancelFunc, done <-chan struct{}, failures chan<- error) {
	interval := c.config.LeaseDuration / 3
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			renewed, err := c.store.RenewWorkflowNodeLease(context.WithoutCancel(ctx), node.RunID, node.NodeID, attempt.ID, attempt.LeaseOwner, time.Now().UTC().Add(c.config.LeaseDuration))
			if err == nil && renewed {
				continue
			}
			if err == nil {
				err = fmt.Errorf("workflow node lease is no longer owned by %s", attempt.LeaseOwner)
			}
			select {
			case failures <- err:
			default:
			}
			cancel()
			return
		}
	}
}

func workflowRetryBackoff(policy RetryPolicy, completedAttempt int) time.Duration {
	initial := float64(policy.InitialBackoffMs)
	if initial < 0 {
		initial = 0
	}
	power := math.Max(0, float64(completedAttempt-1))
	value := initial * math.Pow(policy.Multiplier, power)
	maximum := float64(policy.MaxBackoffMs)
	if maximum > 0 && value > maximum {
		value = maximum
	}
	return time.Duration(value) * time.Millisecond
}

func workflowNodeByID(spec WorkflowSpec, nodeID string) (NodeSpec, bool) {
	for _, node := range spec.Nodes {
		if node.ID == nodeID {
			return node, true
		}
	}
	return NodeSpec{}, false
}

func firstNonEmptyError(values ...error) string {
	for _, value := range values {
		if value != nil && strings.TrimSpace(value.Error()) != "" {
			return value.Error()
		}
	}
	return "workflow node execution failed"
}
