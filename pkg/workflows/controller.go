package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	domain "agent-compose/pkg/model"
)

type ControllerStore interface {
	GetWorkflow(context.Context, string) (Workflow, error)
	GetWorkflowRevision(context.Context, string, int64) (WorkflowRevision, error)
	ListWorkflowTriggers(context.Context, string, bool) ([]WorkflowTrigger, error)
	GetAgentDefinition(context.Context, string) (domain.AgentDefinition, error)
	ListGlobalEnv(context.Context) ([]domain.SandboxEnvVar, error)

	CreateWorkflowRun(context.Context, WorkflowRun, []WorkflowNodeRun) (WorkflowRun, bool, error)
	FindWorkflowRunByClientRequest(context.Context, string, string) (WorkflowRun, bool, error)
	GetWorkflowRun(context.Context, string) (WorkflowRun, error)
	ListWorkflowRuns(context.Context, string, RunStatus, int, int) ([]WorkflowRun, error)
	RequestWorkflowRunCancelWithReason(context.Context, string, string, time.Time) (bool, error)
	UpdateWorkflowRunOutput(context.Context, string, string, string) (bool, error)
	FinishWorkflowRun(context.Context, string, RunStatus, string, time.Time) (bool, error)

	GetWorkflowNodeRun(context.Context, string, string) (WorkflowNodeRun, error)
	ListWorkflowNodeRuns(context.Context, string) ([]WorkflowNodeRun, error)
	SetWorkflowNodeReady(context.Context, string, string, string, string, time.Time) (bool, error)
	ClaimReadyWorkflowNode(context.Context, string, time.Time, time.Time) (WorkflowNodeRun, WorkflowNodeAttempt, bool, error)
	RenewWorkflowNodeLease(context.Context, string, string, string, string, time.Time) (bool, error)
	SetWorkflowNodeSandbox(context.Context, string, string, string, string) (bool, error)
	CompleteWorkflowNodeAttempt(context.Context, WorkflowNodeAttempt, NodeStatus, string, time.Time) (WorkflowNodeRun, bool, error)
	SetWorkflowNodeTerminal(context.Context, string, string, NodeStatus, NodeStatus, string, time.Time) (bool, error)
	ListWorkflowNodeAttempts(context.Context, string, string) ([]WorkflowNodeAttempt, error)
	ListExpiredWorkflowNodeAttempts(context.Context, time.Time, int) ([]WorkflowNodeAttempt, error)
	AppendWorkflowRunEvent(context.Context, WorkflowRunEvent) (WorkflowRunEvent, error)
	ListWorkflowRunEvents(context.Context, string, int64, int) ([]WorkflowRunEvent, error)
}

type RunSandboxCleaner interface {
	StopWorkflowRunSandboxes(context.Context, string) error
}

type ControllerConfig struct {
	WorkerCount       int
	PollInterval      time.Duration
	LeaseDuration     time.Duration
	RecoveryBatchSize int
}

type Controller struct {
	store       ControllerStore
	executors   *ExecutorRegistry
	catalog     *NodeCatalog
	expressions *ExpressionEnvironment
	artifacts   *ArtifactStore
	events      *EventHub
	sandboxes   RunSandboxCleaner
	config      ControllerConfig

	activeMu sync.Mutex
	active   map[string]activeWorkflowAttempt
	locksMu  sync.Mutex
	locks    map[string]*workflowRunLock
}

type activeWorkflowAttempt struct {
	runID  string
	cancel context.CancelFunc
}

type workflowRunLock struct {
	mu   sync.Mutex
	refs int
}

func NewController(
	store ControllerStore,
	executors *ExecutorRegistry,
	catalog *NodeCatalog,
	expressions *ExpressionEnvironment,
	artifacts *ArtifactStore,
	events *EventHub,
	sandboxes RunSandboxCleaner,
	config ControllerConfig,
) (*Controller, error) {
	if store == nil || executors == nil || artifacts == nil {
		return nil, fmt.Errorf("workflow controller store, executors, and artifact store are required")
	}
	if catalog == nil {
		catalog = NewBuiltinNodeCatalog()
	}
	if expressions == nil {
		var err error
		expressions, err = NewExpressionEnvironment()
		if err != nil {
			return nil, err
		}
	}
	if events == nil {
		events = NewEventHub()
	}
	if config.WorkerCount <= 0 {
		config.WorkerCount = DefaultMaxParallelNodes
	}
	if config.PollInterval <= 0 {
		config.PollInterval = 100 * time.Millisecond
	}
	if config.LeaseDuration <= 0 {
		config.LeaseDuration = 30 * time.Second
	}
	if config.RecoveryBatchSize <= 0 || config.RecoveryBatchSize > 500 {
		config.RecoveryBatchSize = 100
	}
	return &Controller{
		store: store, executors: executors, catalog: catalog, expressions: expressions,
		artifacts: artifacts, events: events, sandboxes: sandboxes, config: config,
		active: make(map[string]activeWorkflowAttempt), locks: make(map[string]*workflowRunLock),
	}, nil
}

func (c *Controller) EventHub() *EventHub {
	if c == nil {
		return nil
	}
	return c.events
}

func (c *Controller) StartWorkflowRun(ctx context.Context, request StartRunRequest) (StartRunResult, error) {
	if c == nil || c.store == nil {
		return StartRunResult{}, fmt.Errorf("workflow controller is unavailable")
	}
	request.WorkflowID = strings.TrimSpace(request.WorkflowID)
	request.TriggerNodeID = strings.TrimSpace(request.TriggerNodeID)
	request.ClientRequestID = strings.TrimSpace(request.ClientRequestID)
	if request.WorkflowID == "" || request.TriggerNodeID == "" {
		return StartRunResult{}, domain.ResourceError(domain.ErrInvalidArgument, "workflow run", "", "workflow and trigger node ids are required", nil)
	}
	if request.ClientRequestID != "" {
		existing, found, findErr := c.store.FindWorkflowRunByClientRequest(ctx, request.WorkflowID, request.ClientRequestID)
		if findErr != nil {
			return StartRunResult{}, findErr
		}
		if found {
			return StartRunResult{Run: existing, Deduplicated: true}, nil
		}
	}
	workflow, err := c.store.GetWorkflow(ctx, request.WorkflowID)
	if err != nil {
		return StartRunResult{}, err
	}
	if !workflow.Enabled {
		return StartRunResult{}, domain.ResourceError(domain.ErrFailedPrecondition, "workflow", workflow.ID, "workflow is disabled", nil)
	}
	if request.Revision == 0 {
		request.Revision = workflow.CurrentRevision
	}
	if request.Revision <= 0 {
		return StartRunResult{}, domain.ResourceError(domain.ErrFailedPrecondition, "workflow", workflow.ID, "workflow has no published revision", nil)
	}
	revision, err := c.store.GetWorkflowRevision(ctx, workflow.ID, request.Revision)
	if err != nil {
		return StartRunResult{}, err
	}
	spec, err := DecodeWorkflowSpec(revision.SpecJSON)
	if err != nil {
		return StartRunResult{}, err
	}
	prepared, err := PrepareWorkflowSpec(spec, c.catalog)
	if err != nil {
		return StartRunResult{}, err
	}
	if request.EventChainDepth < 0 || request.EventChainDepth > prepared.Spec.Settings.MaxEventChainDepth {
		return StartRunResult{}, domain.ResourceError(domain.ErrFailedPrecondition, "workflow run", workflow.ID, fmt.Sprintf("event chain depth %d exceeds workflow limit %d", request.EventChainDepth, prepared.Spec.Settings.MaxEventChainDepth), nil)
	}
	trigger, found := workflowTriggerForNode(prepared.Spec, request.TriggerNodeID)
	if !found {
		return StartRunResult{}, domain.ResourceError(domain.ErrInvalidArgument, "workflow trigger", request.TriggerNodeID, "trigger node is not declared by this revision", nil)
	}
	if !trigger.Enabled {
		return StartRunResult{}, domain.ResourceError(domain.ErrFailedPrecondition, "workflow trigger", trigger.ID, "workflow trigger is disabled in this revision", nil)
	}
	if request.Revision == workflow.CurrentRevision {
		projections, projectionErr := c.store.ListWorkflowTriggers(ctx, workflow.ID, false)
		if projectionErr != nil {
			return StartRunResult{}, projectionErr
		}
		for _, projection := range projections {
			if projection.ID == trigger.ID && !projection.Enabled {
				return StartRunResult{}, domain.ResourceError(domain.ErrFailedPrecondition, "workflow trigger", trigger.ID, "workflow trigger is disabled", nil)
			}
		}
	}
	runInput := request.Input
	if runInput == nil {
		runInput = map[string]any{}
	}
	if _, err := marshalWorkflowValue(runInput, map[string]any{}); err != nil {
		return StartRunResult{}, domain.ResourceError(domain.ErrInvalidArgument, "workflow run input", workflow.ID, err.Error(), err)
	}
	frozenAgentsJSON, err := c.freezeWorkflowAgents(ctx, prepared.Spec)
	if err != nil {
		return StartRunResult{}, err
	}
	runID := NewWorkflowRunID()
	if request.ClientRequestID != "" {
		runID, err = StableWorkflowRunID(workflow.ID, revision.Revision, request.TriggerNodeID, request.ClientRequestID)
		if err != nil {
			return StartRunResult{}, err
		}
	}
	storedInput, err := c.artifacts.PersistRunInput(ctx, runID, runInput)
	if err != nil {
		return StartRunResult{}, fmt.Errorf("persist workflow run input: %w", err)
	}
	inputJSON := storedInput.JSON
	now := time.Now().UTC()
	nodes := make([]WorkflowNodeRun, 0, len(prepared.Spec.Nodes))
	completed := 0
	for _, node := range prepared.Spec.Nodes {
		status := NodeStatusBlocked
		input := "{}"
		inputArtifactRef := ""
		var completedAt time.Time
		if node.ID == request.TriggerNodeID {
			status = NodeStatusReady
			input = inputJSON
			inputArtifactRef = storedInput.ArtifactRef
		} else if c.catalog.IsTrigger(node.Type, node.Version) {
			status = NodeStatusSkipped
			completedAt = now
			completed++
		}
		nodes = append(nodes, WorkflowNodeRun{
			RunID: runID, WorkflowID: workflow.ID, Revision: revision.Revision,
			NodeID: node.ID, NodeName: node.Name, NodeType: node.Type, Status: status,
			InputJSON: input, InputArtifactRef: inputArtifactRef, OutputJSON: "{}", MaxAttempts: node.Retry.MaxAttempts,
			SandboxGroup: node.SandboxGroup, ReadyAt: statusReadyAt(status, now), CompletedAt: completedAt,
		})
	}
	run := WorkflowRun{
		ID: runID, WorkflowID: workflow.ID, WorkflowName: workflow.Name, Revision: revision.Revision,
		SpecHash: revision.SpecHash, TriggerID: trigger.ID, TriggerNodeID: request.TriggerNodeID,
		ClientRequestID: request.ClientRequestID, InputJSON: inputJSON, InputArtifactRef: storedInput.ArtifactRef,
		OutputJSON: "{}", FrozenAgentsJSON: frozenAgentsJSON,
		Status: RunStatusQueued, ArtifactsDir: c.artifacts.RunDir(runID), CorrelationID: strings.TrimSpace(request.CorrelationID),
		ParentEventID: strings.TrimSpace(request.ParentEventID), ParentRunID: strings.TrimSpace(request.ParentRunID), EventChainDepth: request.EventChainDepth,
		ConcurrencyPolicy: prepared.Spec.Settings.ConcurrencyPolicy, MaxParallelNodes: prepared.Spec.Settings.MaxParallelNodes,
		TotalNodeCount: len(nodes), CompletedNodeCount: completed, CreatedAt: now, UpdatedAt: now,
	}
	stored, created, err := c.store.CreateWorkflowRun(ctx, run, nodes)
	if err != nil {
		return StartRunResult{}, err
	}
	if !created {
		return StartRunResult{Run: stored, Deduplicated: true}, nil
	}
	for _, node := range nodes {
		if node.Status == NodeStatusSkipped {
			_, _ = c.store.AppendWorkflowRunEvent(ctx, WorkflowRunEvent{RunID: run.ID, Type: RunEventNodeSkipped, NodeID: node.NodeID, NodeStatus: NodeStatusSkipped, PayloadJSON: `{"reason":"unselected trigger"}`, CreatedAt: now})
		}
	}
	c.notify(run.ID)
	warnings := make([]string, 0)
	validation := ValidateWorkflowSpec(prepared.Spec, c.catalog)
	for _, issue := range validation.Issues {
		if issue.Severity == ValidationSeverityWarning {
			warnings = append(warnings, issue.Message)
		}
	}
	return StartRunResult{Run: stored, Started: true, Warnings: warnings}, nil
}

func (c *Controller) GetWorkflowRun(ctx context.Context, runID string, includeNodes bool) (WorkflowRunDetail, error) {
	run, err := c.store.GetWorkflowRun(ctx, strings.TrimSpace(runID))
	if err != nil {
		return WorkflowRunDetail{}, err
	}
	detail := WorkflowRunDetail{Run: run}
	if includeNodes {
		detail.NodeRuns, err = c.store.ListWorkflowNodeRuns(ctx, run.ID)
	}
	return detail, err
}

func (c *Controller) ListWorkflowRuns(ctx context.Context, options WorkflowRunListOptions) (WorkflowRunListResult, error) {
	all := make([]WorkflowRun, 0)
	for offset := 0; ; offset += 500 {
		items, err := c.store.ListWorkflowRuns(ctx, strings.TrimSpace(options.WorkflowID), options.Status, 500, offset)
		if err != nil {
			return WorkflowRunListResult{}, err
		}
		all = append(all, items...)
		if len(items) < 500 {
			break
		}
	}
	filtered := all[:0]
	for _, run := range all {
		if options.Revision > 0 && run.Revision != options.Revision {
			continue
		}
		if trigger := strings.TrimSpace(options.TriggerID); trigger != "" && run.TriggerID != trigger {
			continue
		}
		if !options.StartedFrom.IsZero() && (run.StartedAt.IsZero() || run.StartedAt.Before(options.StartedFrom)) {
			continue
		}
		if !options.StartedTo.IsZero() && (run.StartedAt.IsZero() || run.StartedAt.After(options.StartedTo)) {
			continue
		}
		filtered = append(filtered, run)
	}
	limit := options.Limit
	if limit <= 0 {
		limit = 50
	}
	offset := options.Offset
	if offset < 0 {
		offset = 0
	}
	end := offset + limit
	if offset > len(filtered) {
		offset = len(filtered)
	}
	if end > len(filtered) {
		end = len(filtered)
	}
	page := append([]WorkflowRun(nil), filtered[offset:end]...)
	next := offset + len(page)
	return WorkflowRunListResult{Runs: page, TotalCount: len(filtered), HasMore: next < len(filtered), NextOffset: next}, nil
}

func (c *Controller) GetWorkflowNodeRun(ctx context.Context, runID, nodeID string) (WorkflowNodeRunDetail, error) {
	node, err := c.store.GetWorkflowNodeRun(ctx, strings.TrimSpace(runID), strings.TrimSpace(nodeID))
	if err != nil {
		return WorkflowNodeRunDetail{}, err
	}
	attempts, err := c.store.ListWorkflowNodeAttempts(ctx, node.RunID, node.NodeID)
	return WorkflowNodeRunDetail{NodeRun: node, Attempts: attempts}, err
}

func (c *Controller) RequestStop(ctx context.Context, runID, reason string) (WorkflowRun, bool, error) {
	runID = strings.TrimSpace(runID)
	requested, err := c.store.RequestWorkflowRunCancelWithReason(ctx, runID, strings.TrimSpace(reason), time.Now().UTC())
	if err != nil {
		return WorkflowRun{}, false, err
	}
	if requested {
		c.cancelRun(runID)
		if reconcileErr := c.reconcileRun(context.WithoutCancel(ctx), runID); reconcileErr != nil {
			return WorkflowRun{}, true, reconcileErr
		}
		c.notify(runID)
	}
	run, err := c.store.GetWorkflowRun(ctx, runID)
	return run, requested, err
}

func (c *Controller) ListWorkflowRunEvents(ctx context.Context, runID string, afterSequence int64, limit int) ([]WorkflowRunEvent, error) {
	return c.store.ListWorkflowRunEvents(ctx, runID, afterSequence, limit)
}

func (c *Controller) Run(ctx context.Context) error {
	if err := c.Recover(ctx); err != nil {
		slog.Warn("workflow recovery failed before workers started", "error", err)
	}
	var workers sync.WaitGroup
	for workerIndex := 0; workerIndex < c.config.WorkerCount; workerIndex++ {
		workers.Add(1)
		owner := "workflow-worker-" + uuid.NewString()
		go func() {
			defer workers.Done()
			c.workerLoop(ctx, owner)
		}()
	}
	recoveryTicker := time.NewTicker(c.config.LeaseDuration)
	defer recoveryTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			c.cancelAll()
			workers.Wait()
			return nil
		case <-recoveryTicker.C:
			if err := c.Recover(ctx); err != nil && !errors.Is(err, context.Canceled) {
				slog.Error("workflow attempt recovery failed", "error", err)
			}
		}
	}
}

func (c *Controller) workerLoop(ctx context.Context, owner string) {
	ticker := time.NewTicker(c.config.PollInterval)
	defer ticker.Stop()
	for {
		worked, err := c.ProcessOnce(ctx, owner)
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("workflow worker iteration failed", "owner", owner, "error", err)
		}
		if worked {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Controller) freezeWorkflowAgents(ctx context.Context, spec WorkflowSpec) (string, error) {
	globalEnv, err := c.store.ListGlobalEnv(ctx)
	if err != nil {
		return "", err
	}
	agents := make(map[string]domain.AgentDefinition)
	for _, node := range spec.Nodes {
		if node.Type != NodeTypeAgent {
			continue
		}
		config, err := DecodeNodeConfig(node)
		if err != nil {
			return "", err
		}
		agentID := configString(config, "agent_definition_id")
		if _, exists := agents[agentID]; exists {
			continue
		}
		definition, err := c.store.GetAgentDefinition(ctx, agentID)
		if err != nil {
			return "", err
		}
		if !definition.Enabled || !definition.DeletedAt.IsZero() {
			return "", domain.ResourceError(domain.ErrFailedPrecondition, "agent definition", agentID, "agent definition is disabled", nil)
		}
		definition.EnvItems = domain.MergeEnvItems(globalEnv, definition.EnvItems)
		agents[agentID] = definition
	}
	encoded, err := json.Marshal(agents)
	if err != nil {
		return "", fmt.Errorf("encode frozen workflow agents: %w", err)
	}
	return string(encoded), nil
}

func workflowTriggerForNode(spec WorkflowSpec, nodeID string) (WorkflowTriggerSpec, bool) {
	for _, trigger := range spec.Triggers {
		if trigger.NodeID == nodeID {
			return trigger, true
		}
	}
	return WorkflowTriggerSpec{}, false
}

func statusReadyAt(status NodeStatus, now time.Time) time.Time {
	if status == NodeStatusReady {
		return now
	}
	return time.Time{}
}

func marshalWorkflowValue(value any, fallback any) (string, error) {
	if value == nil {
		value = fallback
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode workflow JSON value: %w", err)
	}
	return string(encoded), nil
}

func (c *Controller) notify(runID string) {
	if c != nil && c.events != nil {
		c.events.Publish(WorkflowRunEvent{RunID: runID, CreatedAt: time.Now().UTC()})
	}
}

func (c *Controller) registerAttempt(attemptID, runID string, cancel context.CancelFunc) {
	c.activeMu.Lock()
	c.active[attemptID] = activeWorkflowAttempt{runID: runID, cancel: cancel}
	c.activeMu.Unlock()
}

func (c *Controller) unregisterAttempt(attemptID string) {
	c.activeMu.Lock()
	delete(c.active, attemptID)
	c.activeMu.Unlock()
}

func (c *Controller) cancelRun(runID string) {
	c.activeMu.Lock()
	items := make([]context.CancelFunc, 0)
	for _, attempt := range c.active {
		if attempt.runID == runID {
			items = append(items, attempt.cancel)
		}
	}
	c.activeMu.Unlock()
	for _, cancel := range items {
		cancel()
	}
}

func (c *Controller) cancelAll() {
	c.activeMu.Lock()
	items := make([]context.CancelFunc, 0, len(c.active))
	for _, attempt := range c.active {
		items = append(items, attempt.cancel)
	}
	c.activeMu.Unlock()
	for _, cancel := range items {
		cancel()
	}
}

func (c *Controller) lockRun(runID string) func() {
	c.locksMu.Lock()
	lock := c.locks[runID]
	if lock == nil {
		lock = &workflowRunLock{}
		c.locks[runID] = lock
	}
	lock.refs++
	c.locksMu.Unlock()
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		c.locksMu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(c.locks, runID)
		}
		c.locksMu.Unlock()
	}
}

func sortedWorkflowNodeIDs(nodes map[string]WorkflowNodeRun) []string {
	ids := make([]string, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
