package adapters

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"agent-compose/pkg/capabilities"
	"agent-compose/pkg/capability"
	appconfig "agent-compose/pkg/config"
	"agent-compose/pkg/execution"
	"agent-compose/pkg/llms"
	domain "agent-compose/pkg/model"
	"agent-compose/pkg/storage/configstore"
	"agent-compose/pkg/storage/sessionstore"
	"agent-compose/pkg/workflows"
)

func TestWorkflowRunFrozenAgentResolver(t *testing.T) {
	definition := domain.AgentDefinition{
		ID: "agent-analysis", Name: "Analysis", Enabled: true, Provider: "codex", Model: "frozen-model", ConfigJSON: "{}",
	}
	encoded, err := json.Marshal(map[string]any{"agents": map[string]domain.AgentDefinition{definition.ID: definition}})
	if err != nil {
		t.Fatal(err)
	}
	resolver := NewWorkflowRunFrozenAgentResolver(workflowRunReaderFunc(func(context.Context, string) (workflows.WorkflowRun, error) {
		return workflows.WorkflowRun{ID: "run-1", FrozenAgentsJSON: string(encoded)}, nil
	}))
	resolved, err := resolver.ResolveWorkflowAgentDefinition(context.Background(), "run-1", definition.ID)
	if err != nil {
		t.Fatalf("ResolveWorkflowAgentDefinition returned error: %v", err)
	}
	if resolved.Model != "frozen-model" || resolved.ID != definition.ID {
		t.Fatalf("resolved definition = %#v", resolved)
	}
	if _, err := resolver.ResolveWorkflowAgentDefinition(context.Background(), "run-1", "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing frozen definition error = %v, want ErrNotFound", err)
	}
}

func TestWorkflowAgentInvokerUsesFrozenDefinitionAndStructuredOutput(t *testing.T) {
	definition := domain.AgentDefinition{
		ID: "agent-1", Name: "Frozen", Enabled: true, Provider: "codex", Model: "model-frozen", SystemPrompt: "frozen prompt", ConfigJSON: "{}",
	}
	var sandboxRequest WorkflowSandboxRequest
	var executeRequest execution.ExecuteAgentRequest
	invoker := NewWorkflowAgentInvoker(
		workflowFrozenAgentResolverFunc(func(context.Context, string, string) (domain.AgentDefinition, error) { return definition, nil }),
		workflowSandboxEnsurerFunc(func(_ context.Context, request WorkflowSandboxRequest) (*domain.Sandbox, error) {
			sandboxRequest = request
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "sandbox-1", VMStatus: domain.VMStatusRunning}}, nil
		}),
		workflowAgentExecutionFunc(func(_ context.Context, _ *domain.Sandbox, request execution.ExecuteAgentRequest, frozen domain.AgentDefinition) (domain.NotebookCell, error) {
			executeRequest = request
			if frozen.SystemPrompt != "frozen prompt" {
				t.Fatalf("frozen definition = %#v", frozen)
			}
			return domain.NotebookCell{ID: "cell-1", Output: `{"risk":"high"}`, Success: true, AgentThreadID: "thread-1"}, nil
		}),
	)
	result, err := invoker.InvokeAgent(context.Background(), workflows.AgentInvocationRequest{
		AgentDefinitionID: definition.ID, Prompt: "analyze", OutputSchemaJSON: `{"type":"object"}`,
		Timeout: time.Second, SandboxGroup: "shared", RunID: "run-1", NodeID: "node-agent", ExecutionID: "exec-1", IdempotencyKey: "idem-1",
	})
	if err != nil {
		t.Fatalf("InvokeAgent returned error: %v", err)
	}
	output, ok := result.JSON.(map[string]any)
	if !ok || output["risk"] != "high" || result.Text != `{"risk":"high"}` || result.AgentThreadID != "thread-1" {
		t.Fatalf("result = %#v", result)
	}
	if sandboxRequest.AgentDefinition == nil || sandboxRequest.AgentDefinition.Model != "model-frozen" || sandboxRequest.SandboxGroup != "shared" {
		t.Fatalf("sandbox request = %#v", sandboxRequest)
	}
	env := domain.SandboxEnvMap(executeRequest.ProviderEnvItems)
	if env["AGENT_COMPOSE_WORKFLOW_IDEMPOTENCY_KEY"] != "idem-1" || executeRequest.Model != "model-frozen" {
		t.Fatalf("execute request = %#v, env = %#v", executeRequest, env)
	}
}

func TestWorkflowAgentInvokerHonorsTimeout(t *testing.T) {
	definition := domain.AgentDefinition{ID: "agent-1", Name: "Agent", Enabled: true, Provider: "codex", ConfigJSON: "{}"}
	invoker := NewWorkflowAgentInvoker(
		workflowFrozenAgentResolverFunc(func(context.Context, string, string) (domain.AgentDefinition, error) { return definition, nil }),
		workflowSandboxEnsurerFunc(func(context.Context, WorkflowSandboxRequest) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "sandbox-1", VMStatus: domain.VMStatusRunning}}, nil
		}),
		workflowAgentExecutionFunc(func(ctx context.Context, _ *domain.Sandbox, _ execution.ExecuteAgentRequest, _ domain.AgentDefinition) (domain.NotebookCell, error) {
			<-ctx.Done()
			return domain.NotebookCell{}, ctx.Err()
		}),
	)
	_, err := invoker.InvokeAgent(context.Background(), workflows.AgentInvocationRequest{
		AgentDefinitionID: definition.ID, Prompt: "wait", Timeout: 15 * time.Millisecond, RunID: "run-1", NodeID: "node-1",
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("InvokeAgent timeout error = %v", err)
	}
}

func TestWorkflowCommandInvokerMapsRequestAndCancellation(t *testing.T) {
	var captured domain.LoaderCommandRequest
	invoker := NewWorkflowCommandInvoker(
		workflowSandboxEnsurerFunc(func(context.Context, WorkflowSandboxRequest) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "sandbox-command", VMStatus: domain.VMStatusRunning}}, nil
		}),
		workflowCommandExecutionFunc(func(_ context.Context, _ *domain.Sandbox, request domain.LoaderCommandRequest) (domain.LoaderCommandResult, error) {
			captured = request
			return domain.LoaderCommandResult{Stdout: "ok\n", Output: "ok\n", ExitCode: 0, Success: true, SandboxID: "sandbox-command", CellID: "cell-command"}, nil
		}),
	)
	result, err := invoker.InvokeCommand(context.Background(), workflows.CommandInvocationRequest{
		Mode: "command", Command: "printf", Args: []string{"ok"}, Env: map[string]string{"USER_VAR": "yes"},
		Timeout: time.Second, RunID: "run-1", NodeID: "node-command", ExecutionID: "exec-command", IdempotencyKey: "idem-command",
	})
	if err != nil {
		t.Fatalf("InvokeCommand returned error: %v", err)
	}
	if captured.Mode != "exec" || captured.Env["USER_VAR"] != "yes" || captured.Env["AGENT_COMPOSE_WORKFLOW_IDEMPOTENCY_KEY"] != "idem-command" {
		t.Fatalf("captured command request = %#v", captured)
	}
	if !result.Success || result.SandboxID != "sandbox-command" || result.CellID != "cell-command" {
		t.Fatalf("command result = %#v", result)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	blocking := NewWorkflowCommandInvoker(
		workflowSandboxEnsurerFunc(func(ctx context.Context, _ WorkflowSandboxRequest) (*domain.Sandbox, error) { return nil, ctx.Err() }),
		workflowCommandExecutionFunc(func(context.Context, *domain.Sandbox, domain.LoaderCommandRequest) (domain.LoaderCommandResult, error) {
			return domain.LoaderCommandResult{}, fmt.Errorf("must not execute")
		}),
	)
	if _, err := blocking.InvokeCommand(canceled, workflows.CommandInvocationRequest{Mode: "shell", Script: "sleep 1", RunID: "run-1", NodeID: "node-2"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("InvokeCommand cancellation error = %v", err)
	}
}

func TestWorkflowLLMInvokerHTTPStructuredOutputAndTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Context().Err() != nil {
			t.Fatalf("request context error: %v", request.Context().Err())
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"response-1","model":"gpt-test","output":[{"finish_reason":"stop","content":[{"text":"{\"score\":9}"}]}]}`))
	}))
	defer server.Close()
	client := server.Client()
	invoker := NewWorkflowLLMInvoker(workflowLLMGenerateFunc(func(ctx context.Context, prompt, model, schema string) (llms.GenerateResult, error) {
		return llms.Generate(ctx, client, llms.GenerateRequest{
			Endpoint: server.URL, Protocol: llms.APIProtocolResponses, Prompt: prompt, Model: model, OutputSchemaJSON: schema,
		})
	}))
	result, err := invoker.InvokeLLM(context.Background(), workflows.LLMInvocationRequest{
		Prompt: "score", Model: "gpt-test", OutputSchemaJSON: `{"type":"object"}`, Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("InvokeLLM returned error: %v", err)
	}
	structured, ok := result.JSON.(map[string]any)
	if !ok || fmt.Sprint(structured["score"]) != "9" || result.ResponseID != "response-1" {
		t.Fatalf("LLM result = %#v", result)
	}

	timeoutInvoker := NewWorkflowLLMInvoker(workflowLLMGenerateFunc(func(ctx context.Context, _, _, _ string) (llms.GenerateResult, error) {
		<-ctx.Done()
		return llms.GenerateResult{}, ctx.Err()
	}))
	if _, err := timeoutInvoker.InvokeLLM(context.Background(), workflows.LLMInvocationRequest{Prompt: "wait", Timeout: 15 * time.Millisecond}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("InvokeLLM timeout error = %v", err)
	}
}

func TestWorkflowEventPublisherIsDurableAndIdempotent(t *testing.T) {
	store := newWorkflowAdapterConfigStore(t)
	insertWorkflowAdapterRun(t, store, "workflow-events", "run-events")
	if _, err := store.DB().ExecContext(context.Background(), `UPDATE workflow_run SET correlation_id = 'correlation-1', parent_event_id = 'event-parent' WHERE id = 'run-events'`); err != nil {
		t.Fatal(err)
	}
	publisher := NewWorkflowEventPublisher(store)
	request := workflows.EventPublishRequest{
		Topic: "workflow.alert", Payload: map[string]any{"severity": 1}, ParentRunID: "run-events", ChainDepth: 3, IdempotencyKey: "run-1/node-1",
	}
	firstValue, err := publisher.PublishWorkflowEvent(context.Background(), request)
	if err != nil {
		t.Fatalf("PublishWorkflowEvent returned error: %v", err)
	}
	secondValue, err := publisher.PublishWorkflowEvent(context.Background(), request)
	if err != nil {
		t.Fatalf("idempotent PublishWorkflowEvent returned error: %v", err)
	}
	first := firstValue.(domain.TopicEventRecord)
	second := secondValue.(domain.TopicEventRecord)
	if first.ID != second.ID || first.Sequence != second.Sequence || first.CorrelationID != "correlation-1" || first.ParentEventID != "event-parent" || first.PublisherRunID != "run-events" || first.PublisherID != "workflow-events" {
		t.Fatalf("published events = %#v / %#v", first, second)
	}
	var envelope workflowPublishedEventEnvelope
	if err := json.Unmarshal([]byte(first.PayloadJSON), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Sequence != first.Sequence || envelope.ChainDepth != 3 || fmt.Sprint(envelope.Body["severity"]) != "1" {
		t.Fatalf("event envelope = %#v", envelope)
	}
	events, err := store.ListEvents(context.Background(), domain.TopicEventFilter{Topic: request.Topic, Limit: 10})
	if err != nil || len(events) != 1 {
		t.Fatalf("durable events = %#v, err = %v", events, err)
	}
	conflict := request
	conflict.Payload = map[string]any{"severity": 2}
	if _, err := publisher.PublishWorkflowEvent(context.Background(), conflict); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("idempotency conflict error = %v", err)
	}
	tooDeep := request
	tooDeep.IdempotencyKey = "other"
	tooDeep.ChainDepth = maxWorkflowPublishedEventChainDepth + 1
	if _, err := publisher.PublishWorkflowEvent(context.Background(), tooDeep); err == nil {
		t.Fatal("expected chain depth error")
	}
}

func TestWorkflowCapabilityActionProviderRegistersAndCallsConnectEndpoint(t *testing.T) {
	largePayload := strings.Repeat("c", workflows.MaxInlineWorkflowJSONBytes+128)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/capsets/notifications/connect/instance-1/pkg.Notify/Send" {
			t.Fatalf("request path = %q", request.URL.Path)
		}
		if request.Header.Get("Authorization") != "Bearer gateway-token" || request.Header.Get("Idempotency-Key") != "idem-action" ||
			request.Header.Get("X-Octobus-Capset") != "notifications" || request.Header.Get("X-Octobus-Instance") != "instance-1" {
			t.Fatalf("request headers = %#v", request.Header)
		}
		var input map[string]any
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
			t.Fatal(err)
		}
		if input["text"] != "hello" {
			t.Fatalf("request input = %#v", input)
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{"message_id": "message-1", "payload": largePayload})
	}))
	defer server.Close()
	provider := &workflowCapabilitiesProviderFake{
		capsets: []capability.Capset{{ID: "notifications", Name: "Notifications", Enabled: true}},
		catalog: capability.Catalog{CapsetID: "notifications", Methods: []capability.Method{{
			InstanceID: "instance-1", MethodFullName: "pkg.Notify/Send", Endpoints: []capability.Endpoint{{
				Protocol: capability.ProtocolConnect, Endpoint: "/capsets/notifications/connect/instance-1/pkg.Notify/Send",
				Procedure: "/pkg.Notify/Send", HTTPMethod: http.MethodPost, ContentTypes: []string{"application/json"},
			}},
		}}},
	}
	actionProvider := NewWorkflowCapabilityActionProvider(provider, workflowCapabilityGatewayStoreFunc(func(context.Context) (domain.CapabilityGatewaySettings, error) {
		return domain.CapabilityGatewaySettings{Addr: server.URL, Token: "gateway-token"}, nil
	}), server.Client())
	registry := workflows.NewActionRegistry()
	if err := RegisterWorkflowCapabilityActionProviders(context.Background(), registry, actionProvider); err != nil {
		t.Fatalf("RegisterWorkflowCapabilityActionProviders returned error: %v", err)
	}
	registered, ok := registry.Lookup("notifications")
	if !ok {
		t.Fatal("notifications capability provider was not registered")
	}
	output, err := registered.ExecuteAction(context.Background(), workflows.ActionRequest{
		Provider: "notifications", Action: "pkg.Notify/Send", Input: map[string]any{"text": "hello"},
		ExecutionID: "execution-action", IdempotencyKey: "idem-action",
	})
	if err != nil {
		t.Fatalf("ExecuteAction returned error: %v", err)
	}
	result, ok := output.(map[string]any)
	if !ok || result["message_id"] != "message-1" || result["payload"] != largePayload {
		t.Fatalf("capability output = %#v", output)
	}
}

func TestWorkflowSandboxManagerGroupsWithinRunOnly(t *testing.T) {
	store := newWorkflowAdapterConfigStore(t)
	insertWorkflowAdapterRun(t, store, "workflow-1", "run-1")
	insertWorkflowAdapterRun(t, store, "workflow-2", "run-2")
	root := t.TempDir()
	config := &appconfig.Config{
		DataRoot: root, SandboxRoot: filepath.Join(root, "sandboxes"), RuntimeDriver: "boxlite", DefaultImage: "guest:test",
		GuestWorkspacePath: "/workspace", GuestHomePath: "/root", GuestStateRoot: "/state", GuestRuntimeRoot: "/runtime",
		JupyterProxyBasePath: "/jupyter", SandboxStartTimeout: time.Second, SandboxStopTimeout: time.Second,
	}
	sandboxStore, err := sessionstore.NewWithConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	driver := &workflowSandboxDriverFake{}
	manager := NewWorkflowSandboxManager(config, sandboxStore, store, driver, nil, nil, nil, nil)

	const callers = 8
	ids := make(chan string, callers)
	var wait sync.WaitGroup
	for index := 0; index < callers; index++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			sandbox, ensureErr := manager.EnsureWorkflowSandbox(context.Background(), WorkflowSandboxRequest{
				RunID: "run-1", NodeID: fmt.Sprintf("node-%d", index), SandboxGroup: "shared",
			})
			if ensureErr != nil {
				t.Errorf("EnsureWorkflowSandbox returned error: %v", ensureErr)
				return
			}
			ids <- sandbox.Summary.ID
		}(index)
	}
	wait.Wait()
	close(ids)
	sharedID := ""
	for id := range ids {
		if sharedID == "" {
			sharedID = id
		}
		if id != sharedID {
			t.Fatalf("shared group returned different sandboxes: %q and %q", sharedID, id)
		}
	}
	if driver.startCount() != 1 {
		t.Fatalf("sandbox starts = %d, want 1", driver.startCount())
	}

	isolatedOne, err := manager.EnsureWorkflowSandbox(context.Background(), WorkflowSandboxRequest{RunID: "run-1", NodeID: "isolated-1"})
	if err != nil {
		t.Fatal(err)
	}
	isolatedTwo, err := manager.EnsureWorkflowSandbox(context.Background(), WorkflowSandboxRequest{RunID: "run-1", NodeID: "isolated-2"})
	if err != nil {
		t.Fatal(err)
	}
	otherRun, err := manager.EnsureWorkflowSandbox(context.Background(), WorkflowSandboxRequest{RunID: "run-2", NodeID: "node-other", SandboxGroup: "shared"})
	if err != nil {
		t.Fatal(err)
	}
	if isolatedOne.Summary.ID == isolatedTwo.Summary.ID || otherRun.Summary.ID == sharedID {
		t.Fatalf("sandbox isolation failed: %q %q %q %q", sharedID, isolatedOne.Summary.ID, isolatedTwo.Summary.ID, otherRun.Summary.ID)
	}
	if err := manager.StopWorkflowRunSandboxes(context.Background(), "run-1"); err != nil {
		t.Fatalf("StopWorkflowRunSandboxes returned error: %v", err)
	}
	bindings, err := store.ListWorkflowSandboxBindings(context.Background(), "run-1")
	if err != nil || len(bindings) != 0 {
		t.Fatalf("bindings after stop = %#v, err = %v", bindings, err)
	}
	if driver.stopCount() != 3 {
		t.Fatalf("sandbox stops = %d, want 3", driver.stopCount())
	}
}

type workflowRunReaderFunc func(context.Context, string) (workflows.WorkflowRun, error)

func (f workflowRunReaderFunc) GetWorkflowRun(ctx context.Context, id string) (workflows.WorkflowRun, error) {
	return f(ctx, id)
}

type workflowFrozenAgentResolverFunc func(context.Context, string, string) (domain.AgentDefinition, error)

func (f workflowFrozenAgentResolverFunc) ResolveWorkflowAgentDefinition(ctx context.Context, runID, agentID string) (domain.AgentDefinition, error) {
	return f(ctx, runID, agentID)
}

type workflowSandboxEnsurerFunc func(context.Context, WorkflowSandboxRequest) (*domain.Sandbox, error)

func (f workflowSandboxEnsurerFunc) EnsureWorkflowSandbox(ctx context.Context, request WorkflowSandboxRequest) (*domain.Sandbox, error) {
	return f(ctx, request)
}

type workflowAgentExecutionFunc func(context.Context, *domain.Sandbox, execution.ExecuteAgentRequest, domain.AgentDefinition) (domain.NotebookCell, error)

func (f workflowAgentExecutionFunc) ExecuteWorkflowAgentRequest(ctx context.Context, sandbox *domain.Sandbox, request execution.ExecuteAgentRequest, definition domain.AgentDefinition) (domain.NotebookCell, error) {
	return f(ctx, sandbox, request, definition)
}

type workflowCommandExecutionFunc func(context.Context, *domain.Sandbox, domain.LoaderCommandRequest) (domain.LoaderCommandResult, error)

func (f workflowCommandExecutionFunc) ExecuteLoaderCommand(ctx context.Context, sandbox *domain.Sandbox, request domain.LoaderCommandRequest) (domain.LoaderCommandResult, error) {
	return f(ctx, sandbox, request)
}

type workflowLLMGenerateFunc func(context.Context, string, string, string) (llms.GenerateResult, error)

func (f workflowLLMGenerateFunc) Generate(ctx context.Context, prompt, model, schema string) (llms.GenerateResult, error) {
	return f(ctx, prompt, model, schema)
}

type workflowSandboxDriverFake struct {
	mu     sync.Mutex
	starts int
	stops  int
}

type workflowCapabilitiesProviderFake struct {
	capsets []capability.Capset
	catalog capability.Catalog
}

func (p *workflowCapabilitiesProviderFake) Status(context.Context) capability.Status {
	return capability.Status{Configured: true, OK: true, Status: "ok"}
}

func (p *workflowCapabilitiesProviderFake) ListCapsets(context.Context) ([]capability.Capset, error) {
	return append([]capability.Capset(nil), p.capsets...), nil
}

func (p *workflowCapabilitiesProviderFake) Catalog(context.Context, string) (capability.Catalog, error) {
	return p.catalog, nil
}

func (p *workflowCapabilitiesProviderFake) CapabilityGuide(context.Context, string) ([]byte, error) {
	return nil, nil
}

func (p *workflowCapabilitiesProviderFake) ProxyTarget() string { return "" }

var _ capabilities.Provider = (*workflowCapabilitiesProviderFake)(nil)

type workflowCapabilityGatewayStoreFunc func(context.Context) (domain.CapabilityGatewaySettings, error)

func (f workflowCapabilityGatewayStoreFunc) GetCapabilityGateway(ctx context.Context) (domain.CapabilityGatewaySettings, error) {
	return f(ctx)
}

func (d *workflowSandboxDriverFake) StartSandboxVM(context.Context, *domain.Sandbox) error {
	d.mu.Lock()
	d.starts++
	d.mu.Unlock()
	return nil
}

func (d *workflowSandboxDriverFake) StopSandboxVM(context.Context, *domain.Sandbox) error {
	d.mu.Lock()
	d.stops++
	d.mu.Unlock()
	return nil
}

func (d *workflowSandboxDriverFake) startCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.starts
}

func (d *workflowSandboxDriverFake) stopCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stops
}

func newWorkflowAdapterConfigStore(t *testing.T) *configstore.ConfigStore {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+uuid.NewString()+"?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	store := configstore.FromDB(db)
	if err := store.InitSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	return store
}

func insertWorkflowAdapterRun(t *testing.T, store *configstore.ConfigStore, workflowID, runID string) {
	t.Helper()
	now := time.Now().UTC().UnixMilli()
	if _, err := store.DB().ExecContext(context.Background(), `INSERT INTO workflow(id, name, enabled, current_revision, draft_version, spec_hash, created_at, updated_at)
		VALUES(?, ?, 1, 1, 1, 'hash', ?, ?)`, workflowID, workflowID, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().ExecContext(context.Background(), `INSERT INTO workflow_revision(workflow_id, revision, spec_hash, spec_json, created_at)
		VALUES(?, 1, 'hash', '{}', ?)`, workflowID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().ExecContext(context.Background(), `INSERT INTO workflow_run(id, workflow_id, revision, spec_hash, status, created_at, updated_at)
		VALUES(?, ?, 1, 'hash', 'running', ?, ?)`, runID, workflowID, now, now); err != nil {
		t.Fatal(err)
	}
}
