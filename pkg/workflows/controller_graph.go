package workflows

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

func (c *Controller) reconcileRun(ctx context.Context, runID string) error {
	unlock := c.lockRun(runID)
	defer unlock()
	for iteration := 0; iteration < 1024; iteration++ {
		run, err := c.store.GetWorkflowRun(ctx, runID)
		if err != nil {
			return err
		}
		if run.Status.Terminal() {
			return nil
		}
		revision, err := c.store.GetWorkflowRevision(ctx, run.WorkflowID, run.Revision)
		if err != nil {
			return err
		}
		spec, err := DecodeWorkflowSpec(revision.SpecJSON)
		if err != nil {
			return err
		}
		nodeRuns, err := c.store.ListWorkflowNodeRuns(ctx, run.ID)
		if err != nil {
			return err
		}
		runsByID := make(map[string]WorkflowNodeRun, len(nodeRuns))
		for _, node := range nodeRuns {
			runsByID[node.NodeID] = node
		}
		if run.Status == RunStatusCanceling {
			changed, waiting, cancelErr := c.reconcileCancellation(ctx, run, runsByID)
			if cancelErr != nil {
				return cancelErr
			}
			if changed {
				continue
			}
			if waiting {
				return nil
			}
			return c.finishRun(ctx, run, RunStatusCanceled, run.CancelReason, nil)
		}
		fatalNode, fatal := fatalWorkflowNode(spec, runsByID)
		if fatal {
			c.cancelRun(run.ID)
			changed, waiting, failErr := c.reconcileFatalFailure(ctx, run, runsByID, fatalNode)
			if failErr != nil {
				return failErr
			}
			if changed {
				continue
			}
			if waiting {
				return nil
			}
			return c.finishRun(ctx, run, RunStatusFailed, fatalNode.Error, nil)
		}
		expressionContext, err := c.expressionContextFromNodeRuns(ctx, run, nodeRuns)
		if err != nil {
			return err
		}
		changed := false
		for _, nodeID := range sortedWorkflowNodeIDs(runsByID) {
			nodeRun := runsByID[nodeID]
			if nodeRun.Status != NodeStatusBlocked {
				continue
			}
			nodeSpec, ok := workflowNodeByID(spec, nodeID)
			if !ok {
				return fmt.Errorf("workflow node %s is missing from revision", nodeID)
			}
			incoming := incomingWorkflowEdges(spec, nodeID)
			if len(incoming) == 0 {
				updated, updateErr := c.store.SetWorkflowNodeTerminal(ctx, run.ID, nodeID, NodeStatusBlocked, NodeStatusSkipped, "node has no active trigger path", time.Now().UTC())
				if updateErr != nil {
					return updateErr
				}
				changed = changed || updated
				continue
			}
			allSourcesTerminal := true
			activeEdges := make([]EdgeSpec, 0, len(incoming))
			var evaluationErr error
			for _, edge := range incoming {
				sourceRun, exists := runsByID[edge.SourceNodeID]
				if !exists {
					return fmt.Errorf("workflow edge %s source %s has no node run", edge.ID, edge.SourceNodeID)
				}
				if !sourceRun.Status.Terminal() {
					allSourcesTerminal = false
					break
				}
				if sourceRun.Status == NodeStatusSkipped || sourceRun.Status == NodeStatusCanceled {
					continue
				}
				if edge.Condition != "" {
					compiled, compileErr := c.expressions.CompileBoolean(edge.Condition)
					if compileErr != nil {
						evaluationErr = compileErr
						break
					}
					active, evaluateErr := compiled.EvaluateBool(ctx, expressionContext)
					if evaluateErr != nil {
						evaluationErr = evaluateErr
						break
					}
					if !active {
						continue
					}
				}
				activeEdges = append(activeEdges, edge)
			}
			if !allSourcesTerminal {
				continue
			}
			if evaluationErr != nil {
				updated, updateErr := c.store.SetWorkflowNodeTerminal(ctx, run.ID, nodeID, NodeStatusBlocked, NodeStatusFailed, "evaluate incoming edge: "+evaluationErr.Error(), time.Now().UTC())
				if updateErr != nil {
					return updateErr
				}
				changed = changed || updated
				continue
			}
			if len(activeEdges) == 0 {
				updated, updateErr := c.store.SetWorkflowNodeTerminal(ctx, run.ID, nodeID, NodeStatusBlocked, NodeStatusSkipped, "no active incoming edge", time.Now().UTC())
				if updateErr != nil {
					return updateErr
				}
				changed = changed || updated
				continue
			}
			input, inputErr := c.evaluateNodeInput(ctx, nodeSpec, activeEdges, runsByID, expressionContext)
			if inputErr != nil {
				updated, updateErr := c.store.SetWorkflowNodeTerminal(ctx, run.ID, nodeID, NodeStatusBlocked, NodeStatusFailed, "evaluate node input: "+inputErr.Error(), time.Now().UTC())
				if updateErr != nil {
					return updateErr
				}
				changed = changed || updated
				continue
			}
			storedInput, persistErr := c.artifacts.PersistNodeInput(ctx, run.ID, nodeID, input)
			if persistErr != nil {
				return fmt.Errorf("persist workflow node %s input: %w", nodeID, persistErr)
			}
			updated, updateErr := c.store.SetWorkflowNodeReady(ctx, run.ID, nodeID, storedInput.JSON, storedInput.ArtifactRef, time.Now().UTC())
			if updateErr != nil {
				return updateErr
			}
			changed = changed || updated
		}
		if changed {
			c.notify(run.ID)
			continue
		}
		allTerminal := true
		hasRunnable := false
		for _, node := range nodeRuns {
			if !node.Status.Terminal() {
				allTerminal = false
			}
			if node.Status == NodeStatusReady || node.Status == NodeStatusRetryWait || node.Status == NodeStatusRunning {
				hasRunnable = true
			}
		}
		if allTerminal {
			output, outputErr := c.workflowRunOutput(ctx, spec, nodeRuns)
			if outputErr != nil {
				return outputErr
			}
			return c.finishRun(ctx, run, RunStatusSucceeded, "", output)
		}
		if !hasRunnable {
			return c.finishRun(ctx, run, RunStatusFailed, "workflow graph cannot make progress", nil)
		}
		return nil
	}
	return fmt.Errorf("workflow run %s reconciliation did not converge", runID)
}

func (c *Controller) reconcileCancellation(ctx context.Context, run WorkflowRun, nodes map[string]WorkflowNodeRun) (changed, waiting bool, err error) {
	for _, nodeID := range sortedWorkflowNodeIDs(nodes) {
		node := nodes[nodeID]
		if node.Status == NodeStatusRunning {
			waiting = true
			continue
		}
		if node.Status.Terminal() {
			continue
		}
		updated, updateErr := c.store.SetWorkflowNodeTerminal(ctx, run.ID, nodeID, node.Status, NodeStatusCanceled, run.CancelReason, time.Now().UTC())
		if updateErr != nil {
			return changed, waiting, updateErr
		}
		changed = changed || updated
	}
	return changed, waiting, nil
}

func (c *Controller) reconcileFatalFailure(ctx context.Context, run WorkflowRun, nodes map[string]WorkflowNodeRun, fatal WorkflowNodeRun) (changed, waiting bool, err error) {
	reason := "workflow failed after node " + fatal.NodeID
	if fatal.Error != "" {
		reason += ": " + fatal.Error
	}
	for _, nodeID := range sortedWorkflowNodeIDs(nodes) {
		node := nodes[nodeID]
		if node.Status == NodeStatusRunning {
			waiting = true
			continue
		}
		if node.Status.Terminal() {
			continue
		}
		updated, updateErr := c.store.SetWorkflowNodeTerminal(ctx, run.ID, nodeID, node.Status, NodeStatusCanceled, reason, time.Now().UTC())
		if updateErr != nil {
			return changed, waiting, updateErr
		}
		changed = changed || updated
	}
	return changed, waiting, nil
}

func fatalWorkflowNode(spec WorkflowSpec, nodes map[string]WorkflowNodeRun) (WorkflowNodeRun, bool) {
	for _, nodeID := range sortedWorkflowNodeIDs(nodes) {
		run := nodes[nodeID]
		if run.Status != NodeStatusFailed {
			continue
		}
		node, ok := workflowNodeByID(spec, nodeID)
		if !ok || node.FailurePolicy != NodeFailurePolicyContinue {
			return run, true
		}
	}
	return WorkflowNodeRun{}, false
}

func (c *Controller) evaluateNodeInput(ctx context.Context, node NodeSpec, activeEdges []EdgeSpec, nodes map[string]WorkflowNodeRun, values ExpressionContext) (any, error) {
	if node.InputExpression != "" {
		compiled, err := c.expressions.CompileValue(node.InputExpression)
		if err != nil {
			return nil, err
		}
		return compiled.Evaluate(ctx, values)
	}
	if len(node.InputBindings) > 0 {
		result := make(map[string]any, len(node.InputBindings))
		keys := make([]string, 0, len(node.InputBindings))
		for key := range node.InputBindings {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			compiled, err := c.expressions.CompileValue(node.InputBindings[key])
			if err != nil {
				return nil, err
			}
			value, err := compiled.Evaluate(ctx, values)
			if err != nil {
				return nil, err
			}
			result[key] = value
		}
		return result, nil
	}
	if len(activeEdges) == 1 {
		return c.plainNodeOutput(ctx, nodes[activeEdges[0].SourceNodeID])
	}
	result := make(map[string]any, len(activeEdges))
	for _, edge := range activeEdges {
		value, err := c.plainNodeOutput(ctx, nodes[edge.SourceNodeID])
		if err != nil {
			return nil, err
		}
		key := edge.SourceNodeID
		if edge.TargetPort != "" && edge.TargetPort != "input" {
			key = edge.TargetPort
		}
		if _, exists := result[key]; exists {
			key = edge.SourceNodeID
		}
		result[key] = value
	}
	return result, nil
}

func (c *Controller) expressionContext(ctx context.Context, run WorkflowRun, spec WorkflowSpec) (ExpressionContext, error) {
	nodes, err := c.store.ListWorkflowNodeRuns(ctx, run.ID)
	if err != nil {
		return ExpressionContext{}, err
	}
	return c.expressionContextFromNodeRuns(ctx, run, nodes)
}

func (c *Controller) expressionContextFromNodeRuns(ctx context.Context, run WorkflowRun, nodes []WorkflowNodeRun) (ExpressionContext, error) {
	trigger, err := c.artifacts.LoadJSONValue(ctx, run.InputJSON, run.InputArtifactRef)
	if err != nil {
		return ExpressionContext{}, err
	}
	nodeValues := make(map[string]any, len(nodes))
	for _, node := range nodes {
		value, valueErr := c.nodeContextValue(ctx, node)
		if valueErr != nil {
			return ExpressionContext{}, valueErr
		}
		nodeValues[node.NodeID] = value
	}
	return ExpressionContext{
		Trigger: trigger,
		Nodes:   nodeValues,
		Workflow: map[string]any{
			"id": run.WorkflowID, "name": run.WorkflowName, "revision": run.Revision,
		},
		Run: map[string]any{
			"id": run.ID, "status": string(run.Status), "correlation_id": run.CorrelationID,
			"parent_event_id": run.ParentEventID, "parent_run_id": run.ParentRunID,
		},
	}, nil
}

func (c *Controller) nodeContextValue(ctx context.Context, node WorkflowNodeRun) (any, error) {
	output, err := c.plainNodeOutput(ctx, node)
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if object, ok := output.(map[string]any); ok {
		result = make(map[string]any, len(object)+4)
		for key, value := range object {
			result[key] = value
		}
	} else {
		result = map[string]any{"value": output}
	}
	result["_status"] = string(node.Status)
	if node.RawOutput != "" {
		result["_raw_text"] = node.RawOutput
	}
	if node.Error != "" {
		result["_error"] = node.Error
	}
	if len(node.Artifacts) > 0 {
		result["_artifacts"] = node.Artifacts
	}
	return result, nil
}

func (c *Controller) plainNodeOutput(ctx context.Context, node WorkflowNodeRun) (any, error) {
	if node.ArtifactRef != "" {
		return c.artifacts.LoadNodeOutput(ctx, node.ArtifactRef)
	}
	return decodeWorkflowJSONValue(node.OutputJSON)
}

func decodeWorkflowJSONValue(raw string) (any, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		raw = "{}"
	}
	var value any
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		return nil, fmt.Errorf("decode workflow JSON value: %w", err)
	}
	return value, nil
}

func incomingWorkflowEdges(spec WorkflowSpec, nodeID string) []EdgeSpec {
	items := make([]EdgeSpec, 0)
	for _, edge := range spec.Edges {
		if edge.TargetNodeID == nodeID {
			items = append(items, edge)
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items
}

func (c *Controller) workflowRunOutput(ctx context.Context, spec WorkflowSpec, nodes []WorkflowNodeRun) (any, error) {
	hasOutgoing := make(map[string]bool, len(spec.Nodes))
	for _, edge := range spec.Edges {
		hasOutgoing[edge.SourceNodeID] = true
	}
	result := make(map[string]any)
	for _, node := range nodes {
		if hasOutgoing[node.NodeID] || node.Status == NodeStatusSkipped || node.Status == NodeStatusCanceled {
			continue
		}
		value, err := c.nodeContextValue(ctx, node)
		if err != nil {
			return nil, err
		}
		result[node.NodeID] = value
	}
	return result, nil
}

func (c *Controller) finishRun(ctx context.Context, run WorkflowRun, status RunStatus, errorText string, output any) error {
	if output != nil {
		stored, persistErr := c.artifacts.PersistNodeOutput(ctx, run.ID, "__run__", "final", output, "", nil)
		if persistErr != nil {
			return persistErr
		}
		if _, err := c.store.UpdateWorkflowRunOutput(ctx, run.ID, stored.OutputJSON, stored.ArtifactRef); err != nil {
			return err
		}
	}
	finished, err := c.store.FinishWorkflowRun(ctx, run.ID, status, errorText, time.Now().UTC())
	if err != nil {
		return err
	}
	if !finished {
		return nil
	}
	if c.sandboxes != nil {
		if cleanupErr := c.sandboxes.StopWorkflowRunSandboxes(context.WithoutCancel(ctx), run.ID); cleanupErr != nil {
			_, _ = c.store.AppendWorkflowRunEvent(context.WithoutCancel(ctx), WorkflowRunEvent{
				RunID: run.ID, Type: RunEventNodeLog, PayloadJSON: mustWorkflowJSON(map[string]any{"level": "warn", "message": cleanupErr.Error()}), CreatedAt: time.Now().UTC(),
			})
		}
	}
	c.notify(run.ID)
	return nil
}

func mustWorkflowJSON(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(encoded)
}
