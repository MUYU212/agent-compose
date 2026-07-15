package workflows

import (
	"fmt"
	"strconv"
	"strings"

	"agent-compose/pkg/identity"
)

const (
	resourceWorkflow         identity.ResourceKind = "workflow"
	resourceWorkflowRevision identity.ResourceKind = "workflow-revision"
	resourceWorkflowTrigger  identity.ResourceKind = "workflow-trigger"
	resourceWorkflowEdge     identity.ResourceKind = "workflow-edge"
	resourceWorkflowRun      identity.ResourceKind = "workflow-run"
	resourceWorkflowNodeRun  identity.ResourceKind = "workflow-node-run"
	resourceWorkflowAttempt  identity.ResourceKind = "workflow-node-attempt"
	resourceWorkflowDelivery identity.ResourceKind = "workflow-event-delivery"
	resourceWorkflowSandbox  identity.ResourceKind = "workflow-sandbox-group"
)

// NewWorkflowID creates an opaque ID for a user-created workflow.
func NewWorkflowID() string {
	return identity.NewRandomID(resourceWorkflow)
}

// StableWorkflowID is useful for declaratively managed workflows. Namespace
// should identify the owning source (for example, an absolute config path).
func StableWorkflowID(namespace, name string) (string, error) {
	namespace = strings.TrimSpace(namespace)
	name = strings.TrimSpace(name)
	if namespace == "" || name == "" {
		return "", fmt.Errorf("workflow namespace and name are required")
	}
	return identity.NewID(resourceWorkflow, namespace, name), nil
}

func StableWorkflowRevisionID(workflowID string, revision int64) (string, error) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" || revision <= 0 {
		return "", fmt.Errorf("workflow id and positive revision are required")
	}
	return identity.NewID(resourceWorkflowRevision, workflowID, strconv.FormatInt(revision, 10)), nil
}

func StableWorkflowTriggerID(workflowID string, revision int64, nodeID string) (string, error) {
	workflowID = strings.TrimSpace(workflowID)
	nodeID = strings.TrimSpace(nodeID)
	if workflowID == "" || revision <= 0 || nodeID == "" {
		return "", fmt.Errorf("workflow id, positive revision, and trigger node id are required")
	}
	return identity.NewID(resourceWorkflowTrigger, workflowID, strconv.FormatInt(revision, 10), nodeID), nil
}

func StableWorkflowTriggerSpecID(nodeID string, kind TriggerKind) (string, error) {
	nodeID = strings.TrimSpace(nodeID)
	kind = normalizeTriggerKind(kind)
	if nodeID == "" || kind == "" {
		return "", fmt.Errorf("trigger node id and kind are required")
	}
	return identity.NewID(resourceWorkflowTrigger, nodeID, string(kind)), nil
}

func StableWorkflowEdgeID(sourceNodeID, sourcePort, targetNodeID, targetPort string) (string, error) {
	sourceNodeID = strings.TrimSpace(sourceNodeID)
	sourcePort = strings.TrimSpace(sourcePort)
	targetNodeID = strings.TrimSpace(targetNodeID)
	targetPort = strings.TrimSpace(targetPort)
	if sourceNodeID == "" || sourcePort == "" || targetNodeID == "" || targetPort == "" {
		return "", fmt.Errorf("edge source, source port, target, and target port are required")
	}
	return identity.NewID(resourceWorkflowEdge, sourceNodeID, sourcePort, targetNodeID, targetPort), nil
}

func StableWorkflowRunID(workflowID string, revision int64, triggerNodeID, idempotencyKey string) (string, error) {
	workflowID = strings.TrimSpace(workflowID)
	triggerNodeID = strings.TrimSpace(triggerNodeID)
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if workflowID == "" || revision <= 0 || triggerNodeID == "" || idempotencyKey == "" {
		return "", fmt.Errorf("workflow id, positive revision, trigger node id, and idempotency key are required")
	}
	return identity.NewID(resourceWorkflowRun, workflowID, strconv.FormatInt(revision, 10), triggerNodeID, idempotencyKey), nil
}

func NewWorkflowRunID() string {
	return identity.NewRandomID(resourceWorkflowRun)
}

func StableWorkflowNodeRunID(runID, nodeID string) (string, error) {
	runID = strings.TrimSpace(runID)
	nodeID = strings.TrimSpace(nodeID)
	if runID == "" || nodeID == "" {
		return "", fmt.Errorf("workflow run id and node id are required")
	}
	return identity.NewID(resourceWorkflowNodeRun, runID, nodeID), nil
}

func StableWorkflowAttemptID(runID, nodeID string, attempt int) (string, error) {
	runID = strings.TrimSpace(runID)
	nodeID = strings.TrimSpace(nodeID)
	if runID == "" || nodeID == "" || attempt <= 0 {
		return "", fmt.Errorf("workflow run id, node id, and positive attempt are required")
	}
	return identity.NewID(resourceWorkflowAttempt, runID, nodeID, strconv.Itoa(attempt)), nil
}

func StableWorkflowExecutionID(runID, nodeID string, attempt int) (string, error) {
	return StableWorkflowAttemptID(runID, nodeID, attempt)
}

func StableWorkflowEventDeliveryID(eventID, workflowID string, revision int64, triggerNodeID string) (string, error) {
	eventID = strings.TrimSpace(eventID)
	workflowID = strings.TrimSpace(workflowID)
	triggerNodeID = strings.TrimSpace(triggerNodeID)
	if eventID == "" || workflowID == "" || revision <= 0 || triggerNodeID == "" {
		return "", fmt.Errorf("event id, workflow id, positive revision, and trigger node id are required")
	}
	return identity.NewID(resourceWorkflowDelivery, eventID, workflowID, strconv.FormatInt(revision, 10), triggerNodeID), nil
}

func StableWorkflowSandboxGroupID(runID, group string) (string, error) {
	runID = strings.TrimSpace(runID)
	group = strings.TrimSpace(group)
	if runID == "" || group == "" {
		return "", fmt.Errorf("workflow run id and sandbox group are required")
	}
	return identity.NewID(resourceWorkflowSandbox, runID, group), nil
}
