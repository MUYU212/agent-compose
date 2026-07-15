package workflows

import (
	"encoding/json"
	"time"
)

const (
	DefaultNodeVersion        = "v1"
	DefaultMaxParallelNodes   = 4
	DefaultNodeTimeoutMs      = int64(5 * time.Minute / time.Millisecond)
	DefaultMaxEventChainDepth = 16
	DefaultRetryBackoffMs     = int64(time.Second / time.Millisecond)
	DefaultRetryMaxBackoffMs  = int64(30 * time.Second / time.Millisecond)
	DefaultRetryMultiplier    = 2.0
)

// NodeType identifies a node executor contract. Versions evolve independently
// from the workflow API so published revisions remain reproducible.
type NodeType string

const (
	NodeTypeManual        NodeType = "manual"
	NodeTypeCron          NodeType = "cron"
	NodeTypeInterval      NodeType = "interval"
	NodeTypeWebhook       NodeType = "webhook"
	NodeTypeEvent         NodeType = "event"
	NodeTypeCommand       NodeType = "command"
	NodeTypeShell         NodeType = "shell"
	NodeTypeAgent         NodeType = "agent"
	NodeTypeLLM           NodeType = "llm"
	NodeTypeHTTP          NodeType = "http"
	NodeTypeCapability    NodeType = "capability"
	NodeTypeAction        NodeType = "action"
	NodeTypeCondition     NodeType = "condition"
	NodeTypeJSONTransform NodeType = "json_transform"
	NodeTypeLog           NodeType = "log"
	NodeTypePublishEvent  NodeType = "publish_event"
)

type NodeCategory string

const (
	NodeCategoryTrigger     NodeCategory = "trigger"
	NodeCategoryAgent       NodeCategory = "agent"
	NodeCategoryIntegration NodeCategory = "integration"
	NodeCategoryFlow        NodeCategory = "flow"
	NodeCategoryTransform   NodeCategory = "transform"
	NodeCategoryUtility     NodeCategory = "utility"
)

type TriggerKind string

const (
	TriggerKindManual   TriggerKind = "manual"
	TriggerKindCron     TriggerKind = "cron"
	TriggerKindInterval TriggerKind = "interval"
	TriggerKindWebhook  TriggerKind = "webhook"
	TriggerKindEvent    TriggerKind = "event"
)

type WorkflowConcurrencyPolicy string

const (
	WorkflowConcurrencySerial   WorkflowConcurrencyPolicy = "serial"
	WorkflowConcurrencyParallel WorkflowConcurrencyPolicy = "parallel"
)

type NodeFailurePolicy string

const (
	NodeFailurePolicyFailWorkflow NodeFailurePolicy = "fail_workflow"
	NodeFailurePolicyContinue     NodeFailurePolicy = "continue"
)

// WorkflowSpec is the immutable executable document stored by a published
// revision. UI-only position data deliberately lives in the same document so
// loading an older revision reconstructs the exact graph that was published.
type WorkflowSpec struct {
	Name        string                `json:"name"`
	Description string                `json:"description,omitempty"`
	Nodes       []NodeSpec            `json:"nodes"`
	Edges       []EdgeSpec            `json:"edges"`
	Triggers    []WorkflowTriggerSpec `json:"triggers"`
	Settings    WorkflowSettings      `json:"settings"`
	Labels      map[string]string     `json:"labels,omitempty"`
}

type WorkflowSettings struct {
	ConcurrencyPolicy    WorkflowConcurrencyPolicy `json:"concurrency_policy"`
	MaxParallelNodes     int                       `json:"max_parallel_nodes"`
	MaxEventChainDepth   int                       `json:"max_event_chain_depth"`
	DefaultNodeTimeoutMs int64                     `json:"default_node_timeout_ms"`
}

type NodeSpec struct {
	ID              string            `json:"id"`
	Name            string            `json:"name,omitempty"`
	Type            NodeType          `json:"type"`
	Version         string            `json:"version"`
	Config          json.RawMessage   `json:"config"`
	InputBindings   map[string]string `json:"input_bindings,omitempty"`
	InputExpression string            `json:"input_expression,omitempty"`
	TimeoutMs       int64             `json:"timeout_ms,omitempty"`
	Retry           RetryPolicy       `json:"retry"`
	FailurePolicy   NodeFailurePolicy `json:"failure_policy"`
	SandboxGroup    string            `json:"sandbox_group,omitempty"`
	Position        NodePosition      `json:"position"`
	Labels          map[string]string `json:"labels,omitempty"`
}

type NodePosition struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

type RetryPolicy struct {
	MaxAttempts      int     `json:"max_attempts"`
	InitialBackoffMs int64   `json:"initial_backoff_ms"`
	MaxBackoffMs     int64   `json:"max_backoff_ms"`
	Multiplier       float64 `json:"multiplier"`
}

type EdgeSpec struct {
	ID           string `json:"id"`
	SourceNodeID string `json:"source_node_id"`
	SourcePort   string `json:"source_port"`
	TargetNodeID string `json:"target_node_id"`
	TargetPort   string `json:"target_port"`
	Condition    string `json:"condition,omitempty"`
}

type WorkflowTriggerSpec struct {
	ID      string          `json:"trigger_id"`
	NodeID  string          `json:"node_id"`
	Name    string          `json:"name,omitempty"`
	Kind    TriggerKind     `json:"kind"`
	Enabled bool            `json:"enabled"`
	Config  json.RawMessage `json:"config"`
}

// Workflow is the mutable identity and publication pointer. Draft content and
// immutable published revisions are separate records.
type Workflow struct {
	ID              string    `json:"id"`
	Name            string    `json:"name"`
	Description     string    `json:"description,omitempty"`
	Enabled         bool      `json:"enabled"`
	CurrentRevision int64     `json:"current_revision"`
	DraftVersion    int64     `json:"draft_version"`
	SpecHash        string    `json:"spec_hash,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
	RemovedAt       time.Time `json:"removed_at,omitempty"`
}

type WorkflowDraft struct {
	WorkflowID string    `json:"workflow_id"`
	Version    int64     `json:"version"`
	SpecHash   string    `json:"spec_hash,omitempty"`
	SpecJSON   string    `json:"spec_json"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type WorkflowRevision struct {
	WorkflowID string    `json:"workflow_id"`
	Revision   int64     `json:"revision"`
	SpecHash   string    `json:"spec_hash"`
	SpecJSON   string    `json:"spec_json"`
	CreatedAt  time.Time `json:"created_at"`
}

// WorkflowTrigger is the scheduler/event projection of a trigger node in a
// published revision. StartSequence prevents newly enabled event triggers from
// replaying events that predate their publication.
type WorkflowTrigger struct {
	WorkflowID    string      `json:"workflow_id"`
	Revision      int64       `json:"revision"`
	ID            string      `json:"trigger_id"`
	NodeID        string      `json:"node_id"`
	Name          string      `json:"name,omitempty"`
	Kind          TriggerKind `json:"kind"`
	Enabled       bool        `json:"enabled"`
	ConfigJSON    string      `json:"config_json"`
	StartSequence int64       `json:"start_sequence,omitempty"`
	NextFireAt    time.Time   `json:"next_fire_at,omitempty"`
	LastFiredAt   time.Time   `json:"last_fired_at,omitempty"`
	UpdatedAt     time.Time   `json:"updated_at,omitempty"`
}

type RunStatus string

const (
	RunStatusQueued    RunStatus = "queued"
	RunStatusRunning   RunStatus = "running"
	RunStatusCanceling RunStatus = "canceling"
	RunStatusSucceeded RunStatus = "succeeded"
	RunStatusFailed    RunStatus = "failed"
	RunStatusCanceled  RunStatus = "canceled"
)

func (s RunStatus) Valid() bool {
	switch s {
	case RunStatusQueued, RunStatusRunning, RunStatusCanceling, RunStatusSucceeded, RunStatusFailed, RunStatusCanceled:
		return true
	default:
		return false
	}
}

func (s RunStatus) Terminal() bool {
	return s == RunStatusSucceeded || s == RunStatusFailed || s == RunStatusCanceled
}

type NodeStatus string

const (
	NodeStatusBlocked   NodeStatus = "blocked"
	NodeStatusReady     NodeStatus = "ready"
	NodeStatusRunning   NodeStatus = "running"
	NodeStatusRetryWait NodeStatus = "retry_wait"
	NodeStatusSucceeded NodeStatus = "succeeded"
	NodeStatusFailed    NodeStatus = "failed"
	NodeStatusSkipped   NodeStatus = "skipped"
	NodeStatusCanceled  NodeStatus = "canceled"
)

func (s NodeStatus) Valid() bool {
	switch s {
	case NodeStatusBlocked, NodeStatusReady, NodeStatusRunning, NodeStatusRetryWait, NodeStatusSucceeded, NodeStatusFailed, NodeStatusSkipped, NodeStatusCanceled:
		return true
	default:
		return false
	}
}

func (s NodeStatus) Terminal() bool {
	return s == NodeStatusSucceeded || s == NodeStatusFailed || s == NodeStatusSkipped || s == NodeStatusCanceled
}

type AttemptStatus string

const (
	AttemptStatusPending     AttemptStatus = "pending"
	AttemptStatusRunning     AttemptStatus = "running"
	AttemptStatusSucceeded   AttemptStatus = "succeeded"
	AttemptStatusFailed      AttemptStatus = "failed"
	AttemptStatusCanceled    AttemptStatus = "canceled"
	AttemptStatusInterrupted AttemptStatus = "interrupted"
	AttemptStatusUnknown     AttemptStatus = "unknown"
)

func (s AttemptStatus) Valid() bool {
	switch s {
	case AttemptStatusPending, AttemptStatusRunning, AttemptStatusSucceeded, AttemptStatusFailed, AttemptStatusCanceled, AttemptStatusInterrupted, AttemptStatusUnknown:
		return true
	default:
		return false
	}
}

func (s AttemptStatus) Terminal() bool {
	return s != AttemptStatusPending && s != AttemptStatusRunning && s.Valid()
}

type EventDeliveryStatus string

const (
	EventDeliveryStatusPending    EventDeliveryStatus = "pending"
	EventDeliveryStatusProcessing EventDeliveryStatus = "processing"
	EventDeliveryStatusDelivered  EventDeliveryStatus = "delivered"
	EventDeliveryStatusFailed     EventDeliveryStatus = "failed"
	EventDeliveryStatusSkipped    EventDeliveryStatus = "skipped"
)

func (s EventDeliveryStatus) Valid() bool {
	switch s {
	case EventDeliveryStatusPending, EventDeliveryStatusProcessing, EventDeliveryStatusDelivered, EventDeliveryStatusFailed, EventDeliveryStatusSkipped:
		return true
	default:
		return false
	}
}

type RunEventType string

const (
	RunEventRunQueued          RunEventType = "run.queued"
	RunEventRunStarted         RunEventType = "run.started"
	RunEventRunCancelRequested RunEventType = "run.cancel_requested"
	RunEventRunSucceeded       RunEventType = "run.succeeded"
	RunEventRunFailed          RunEventType = "run.failed"
	RunEventRunCanceled        RunEventType = "run.canceled"
	RunEventNodeReady          RunEventType = "node.ready"
	RunEventNodeStarted        RunEventType = "node.started"
	RunEventNodeRetryScheduled RunEventType = "node.retry_scheduled"
	RunEventNodeSucceeded      RunEventType = "node.succeeded"
	RunEventNodeFailed         RunEventType = "node.failed"
	RunEventNodeSkipped        RunEventType = "node.skipped"
	RunEventNodeCanceled       RunEventType = "node.canceled"
	RunEventAttemptInterrupted RunEventType = "attempt.interrupted"
	RunEventNodeOutput         RunEventType = "node.output"
	RunEventNodeLog            RunEventType = "node.log"
)

type WorkflowRun struct {
	ID                 string                    `json:"id"`
	WorkflowID         string                    `json:"workflow_id"`
	WorkflowName       string                    `json:"workflow_name,omitempty"`
	Revision           int64                     `json:"revision"`
	SpecHash           string                    `json:"spec_hash"`
	TriggerID          string                    `json:"trigger_id,omitempty"`
	TriggerNodeID      string                    `json:"trigger_node_id"`
	ClientRequestID    string                    `json:"client_request_id,omitempty"`
	InputJSON          string                    `json:"input_json"`
	InputArtifactRef   string                    `json:"input_artifact_ref,omitempty"`
	OutputJSON         string                    `json:"output_json,omitempty"`
	OutputArtifactRef  string                    `json:"output_artifact_ref,omitempty"`
	FrozenAgentsJSON   string                    `json:"frozen_agents_json,omitempty"`
	Status             RunStatus                 `json:"status"`
	Error              string                    `json:"error,omitempty"`
	ArtifactsDir       string                    `json:"artifacts_dir,omitempty"`
	CorrelationID      string                    `json:"correlation_id,omitempty"`
	ParentEventID      string                    `json:"parent_event_id,omitempty"`
	ParentRunID        string                    `json:"parent_run_id,omitempty"`
	EventChainDepth    int                       `json:"event_chain_depth,omitempty"`
	ConcurrencyPolicy  WorkflowConcurrencyPolicy `json:"concurrency_policy,omitempty"`
	MaxParallelNodes   int                       `json:"max_parallel_nodes,omitempty"`
	TotalNodeCount     int                       `json:"total_node_count,omitempty"`
	CompletedNodeCount int                       `json:"completed_node_count,omitempty"`
	FailedNodeCount    int                       `json:"failed_node_count,omitempty"`
	CancelReason       string                    `json:"cancel_reason,omitempty"`
	CreatedAt          time.Time                 `json:"created_at"`
	StartedAt          time.Time                 `json:"started_at,omitempty"`
	CompletedAt        time.Time                 `json:"completed_at,omitempty"`
	UpdatedAt          time.Time                 `json:"updated_at"`
	CancelRequestedAt  time.Time                 `json:"cancel_requested_at,omitempty"`
}

type WorkflowNodeRun struct {
	RunID            string             `json:"run_id"`
	WorkflowID       string             `json:"workflow_id,omitempty"`
	Revision         int64              `json:"revision,omitempty"`
	NodeID           string             `json:"node_id"`
	NodeName         string             `json:"node_name,omitempty"`
	NodeType         NodeType           `json:"node_type,omitempty"`
	Status           NodeStatus         `json:"status"`
	InputJSON        string             `json:"input_json,omitempty"`
	InputArtifactRef string             `json:"input_artifact_ref,omitempty"`
	OutputJSON       string             `json:"output_json,omitempty"`
	RawOutput        string             `json:"raw_output,omitempty"`
	Error            string             `json:"error,omitempty"`
	ArtifactRef      string             `json:"artifact_ref,omitempty"`
	Artifacts        []WorkflowArtifact `json:"artifacts,omitempty"`
	AttemptCount     int                `json:"attempt_count"`
	MaxAttempts      int                `json:"max_attempts,omitempty"`
	SandboxID        string             `json:"sandbox_id,omitempty"`
	SandboxGroup     string             `json:"sandbox_group,omitempty"`
	LeaseOwner       string             `json:"lease_owner,omitempty"`
	LeaseUntil       time.Time          `json:"lease_until,omitempty"`
	ReadyAt          time.Time          `json:"ready_at,omitempty"`
	CreatedAt        time.Time          `json:"created_at"`
	StartedAt        time.Time          `json:"started_at,omitempty"`
	CompletedAt      time.Time          `json:"completed_at,omitempty"`
	UpdatedAt        time.Time          `json:"updated_at"`
}

type WorkflowNodeAttempt struct {
	ID               string             `json:"id"`
	RunID            string             `json:"run_id"`
	NodeID           string             `json:"node_id"`
	ExecutionID      string             `json:"execution_id"`
	IdempotencyKey   string             `json:"idempotency_key,omitempty"`
	Number           int                `json:"number"`
	Status           AttemptStatus      `json:"status"`
	InputJSON        string             `json:"input_json,omitempty"`
	InputArtifactRef string             `json:"input_artifact_ref,omitempty"`
	OutputJSON       string             `json:"output_json,omitempty"`
	ArtifactRef      string             `json:"artifact_ref,omitempty"`
	RawOutput        string             `json:"raw_output,omitempty"`
	Error            string             `json:"error,omitempty"`
	OutputTruncated  bool               `json:"output_truncated,omitempty"`
	Artifacts        []WorkflowArtifact `json:"artifacts,omitempty"`
	LeaseOwner       string             `json:"lease_owner,omitempty"`
	LeaseUntil       time.Time          `json:"lease_until,omitempty"`
	CreatedAt        time.Time          `json:"created_at"`
	StartedAt        time.Time          `json:"started_at,omitempty"`
	CompletedAt      time.Time          `json:"completed_at,omitempty"`
	UpdatedAt        time.Time          `json:"updated_at"`
}

type WorkflowArtifact struct {
	ID        string `json:"artifact_id"`
	Name      string `json:"name"`
	MediaType string `json:"media_type,omitempty"`
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
}

type WorkflowRunEvent struct {
	ID          string       `json:"event_id,omitempty"`
	RunID       string       `json:"run_id"`
	Sequence    int64        `json:"sequence"`
	Type        RunEventType `json:"type"`
	NodeID      string       `json:"node_id,omitempty"`
	AttemptID   string       `json:"attempt_id,omitempty"`
	RunStatus   RunStatus    `json:"run_status,omitempty"`
	NodeStatus  NodeStatus   `json:"node_status,omitempty"`
	PayloadJSON string       `json:"payload_json,omitempty"`
	CreatedAt   time.Time    `json:"created_at"`
}

type SandboxBinding struct {
	RunID     string    `json:"run_id"`
	GroupID   string    `json:"group_id"`
	SandboxID string    `json:"sandbox_id"`
	Ownership string    `json:"ownership"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type EventDelivery struct {
	EventID       string              `json:"event_id"`
	WorkflowID    string              `json:"workflow_id"`
	TriggerNodeID string              `json:"trigger_node_id"`
	RunID         string              `json:"run_id,omitempty"`
	Revision      int64               `json:"revision"`
	Status        EventDeliveryStatus `json:"status"`
	Error         string              `json:"error,omitempty"`
	CreatedAt     time.Time           `json:"created_at"`
	UpdatedAt     time.Time           `json:"updated_at"`
}

type EventCursor struct {
	Name         string    `json:"name"`
	LastSequence int64     `json:"last_sequence"`
	UpdatedAt    time.Time `json:"updated_at"`
}
