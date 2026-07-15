package workflows

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// NodeExecutionRequest is the immutable input passed to a node executor. The
// logical idempotency key remains stable across attempts; ExecutionID identifies
// one concrete attempt.
type NodeExecutionRequest struct {
	Run               WorkflowRun
	Node              NodeSpec
	Attempt           WorkflowNodeAttempt
	Input             any
	Config            map[string]any
	ExecutionID       string
	IdempotencyKey    string
	ArtifactDir       string
	ExpressionContext ExpressionContext
}

type Artifact struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	MediaType string `json:"media_type,omitempty"`
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
}

type NodeExecutionResult struct {
	Output      any        `json:"output,omitempty"`
	RawOutput   string     `json:"raw_output,omitempty"`
	SandboxID   string     `json:"sandbox_id,omitempty"`
	CellID      string     `json:"cell_id,omitempty"`
	AgentThread string     `json:"agent_thread_id,omitempty"`
	Artifacts   []Artifact `json:"artifacts,omitempty"`
}

type NodeExecutor interface {
	Execute(context.Context, NodeExecutionRequest) (NodeExecutionResult, error)
}

type NodeExecutorFunc func(context.Context, NodeExecutionRequest) (NodeExecutionResult, error)

func (f NodeExecutorFunc) Execute(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
	return f(ctx, request)
}

type ExecutorRegistry struct {
	mu        sync.RWMutex
	executors map[string]NodeExecutor
}

func NewExecutorRegistry() *ExecutorRegistry {
	return &ExecutorRegistry{executors: make(map[string]NodeExecutor)}
}

func (r *ExecutorRegistry) Register(nodeType NodeType, version string, executor NodeExecutor) error {
	if r == nil {
		return fmt.Errorf("workflow executor registry is required")
	}
	if executor == nil {
		return fmt.Errorf("workflow node executor is required")
	}
	key := catalogKey(normalizeNodeType(nodeType), normalizeNodeVersion(version))
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.executors == nil {
		r.executors = make(map[string]NodeExecutor)
	}
	if _, exists := r.executors[key]; exists {
		return fmt.Errorf("workflow executor %s is already registered", key)
	}
	r.executors[key] = executor
	return nil
}

func (r *ExecutorRegistry) Lookup(nodeType NodeType, version string) (NodeExecutor, bool) {
	if r == nil {
		return nil, false
	}
	key := catalogKey(normalizeNodeType(nodeType), normalizeNodeVersion(version))
	r.mu.RLock()
	executor, ok := r.executors[key]
	r.mu.RUnlock()
	return executor, ok
}

func (r *ExecutorRegistry) RegisteredTypes() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	items := make([]string, 0, len(r.executors))
	for key := range r.executors {
		items = append(items, key)
	}
	r.mu.RUnlock()
	sort.Strings(items)
	return items
}

type AgentInvocationRequest struct {
	AgentDefinitionID string
	Prompt            string
	OutputSchemaJSON  string
	Timeout           time.Duration
	SandboxGroup      string
	RunID             string
	NodeID            string
	ExecutionID       string
	IdempotencyKey    string
}

type AgentInvocationResult struct {
	Text          string
	JSON          any
	SandboxID     string
	CellID        string
	AgentThreadID string
	Artifacts     []Artifact
}

type AgentInvoker interface {
	InvokeAgent(context.Context, AgentInvocationRequest) (AgentInvocationResult, error)
}

type CommandInvocationRequest struct {
	Mode           string
	Command        string
	Args           []string
	Script         string
	Cwd            string
	Env            map[string]string
	Timeout        time.Duration
	SandboxGroup   string
	RunID          string
	NodeID         string
	ExecutionID    string
	IdempotencyKey string
	MaxOutputBytes int64
}

type CommandInvocationResult struct {
	Stdout    string
	Stderr    string
	Output    string
	ExitCode  int
	Success   bool
	SandboxID string
	CellID    string
	Artifacts []Artifact
	Truncated bool
}

type CommandInvoker interface {
	InvokeCommand(context.Context, CommandInvocationRequest) (CommandInvocationResult, error)
}

type LLMInvocationRequest struct {
	Prompt           string
	Model            string
	OutputSchemaJSON string
	Timeout          time.Duration
	ExecutionID      string
}

type LLMInvocationResult struct {
	Text       string
	JSON       any
	Model      string
	ResponseID string
}

type LLMInvoker interface {
	InvokeLLM(context.Context, LLMInvocationRequest) (LLMInvocationResult, error)
}

type EventPublishRequest struct {
	Topic          string
	Payload        map[string]any
	CorrelationID  string
	ParentRunID    string
	ChainDepth     int
	IdempotencyKey string
}

type EventPublisher interface {
	PublishWorkflowEvent(context.Context, EventPublishRequest) (any, error)
}

type ActionRequest struct {
	Provider       string
	Action         string
	Input          any
	Config         map[string]any
	ExecutionID    string
	IdempotencyKey string
}

type ActionProvider interface {
	ExecuteAction(context.Context, ActionRequest) (any, error)
}

type ActionRegistry struct {
	mu        sync.RWMutex
	providers map[string]ActionProvider
}

func NewActionRegistry() *ActionRegistry {
	return &ActionRegistry{providers: make(map[string]ActionProvider)}
}

func (r *ActionRegistry) Register(provider string, actionProvider ActionProvider) error {
	if r == nil {
		return fmt.Errorf("workflow action registry is required")
	}
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" || actionProvider == nil {
		return fmt.Errorf("workflow action provider name and implementation are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.providers[provider]; exists {
		return fmt.Errorf("workflow action provider %s is already registered", provider)
	}
	r.providers[provider] = actionProvider
	return nil
}

func (r *ActionRegistry) Lookup(provider string) (ActionProvider, bool) {
	if r == nil {
		return nil, false
	}
	provider = strings.ToLower(strings.TrimSpace(provider))
	r.mu.RLock()
	implementation, ok := r.providers[provider]
	r.mu.RUnlock()
	return implementation, ok
}
