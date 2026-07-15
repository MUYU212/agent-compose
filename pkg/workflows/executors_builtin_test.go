package workflows

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBuiltinExecutorsEvaluateConditionAndTransform(t *testing.T) {
	registry, err := NewBuiltinExecutorRegistry(BuiltinExecutorDependencies{})
	if err != nil {
		t.Fatalf("NewBuiltinExecutorRegistry error = %v", err)
	}
	condition, ok := registry.Lookup(NodeTypeCondition, DefaultNodeVersion)
	if !ok {
		t.Fatal("condition executor not registered")
	}
	request := NodeExecutionRequest{
		Run:    WorkflowRun{ID: "run-1", WorkflowID: "workflow-1", Revision: 2, Status: RunStatusRunning},
		Node:   NodeSpec{ID: "condition", Type: NodeTypeCondition, Version: DefaultNodeVersion},
		Config: map[string]any{"expression": `nodes.analysis.risk == "high"`},
		Input: map[string]any{
			"nodes": map[string]any{"analysis": map[string]any{"risk": "high"}},
		},
	}
	result, err := condition.Execute(context.Background(), request)
	if err != nil {
		t.Fatalf("condition Execute error = %v", err)
	}
	if got := result.Output.(map[string]any)["result"]; got != true {
		t.Fatalf("condition result = %#v", got)
	}

	transform, ok := registry.Lookup(NodeTypeJSONTransform, DefaultNodeVersion)
	if !ok {
		t.Fatal("transform executor not registered")
	}
	request.Node.Type = NodeTypeJSONTransform
	request.Config = map[string]any{"expression": `{"severity": nodes.analysis.risk, "notify": true}`}
	result, err = transform.Execute(context.Background(), request)
	if err != nil {
		t.Fatalf("transform Execute error = %v", err)
	}
	output := result.Output.(map[string]any)
	if output["severity"] != "high" || output["notify"] != true {
		t.Fatalf("transform output = %#v", output)
	}
}

func TestHTTPExecutorSendsIdempotencyKeyAndDecodesJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Idempotency-Key") != "run-1/node-1" {
			t.Errorf("Idempotency-Key = %q", request.Header.Get("Idempotency-Key"))
		}
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("Set-Cookie", "session=super-secret")
		writer.Header().Set("X-API-Key", "super-secret")
		writer.Header().Set("X-Request-ID", "request-123")
		_, _ = writer.Write([]byte(`{"delivered":true}`))
	}))
	defer server.Close()

	registry, err := NewBuiltinExecutorRegistry(BuiltinExecutorDependencies{HTTPClient: server.Client()})
	if err != nil {
		t.Fatalf("NewBuiltinExecutorRegistry error = %v", err)
	}
	executor, _ := registry.Lookup(NodeTypeHTTP, DefaultNodeVersion)
	result, err := executor.Execute(context.Background(), NodeExecutionRequest{
		Run:            WorkflowRun{ID: "run-1"},
		Node:           NodeSpec{ID: "node-1", Type: NodeTypeHTTP, Version: DefaultNodeVersion},
		Config:         map[string]any{"url": server.URL, "method": "post", "body": map[string]any{"message": "hello"}},
		IdempotencyKey: "run-1/node-1",
	})
	if err != nil {
		t.Fatalf("HTTP Execute error = %v", err)
	}
	body := result.Output.(map[string]any)["body"].(map[string]any)
	if body["delivered"] != true {
		t.Fatalf("HTTP body = %#v", body)
	}
	headers := result.Output.(map[string]any)["headers"].(map[string]any)
	if _, ok := headers["set-cookie"]; ok {
		t.Fatalf("HTTP result leaked Set-Cookie: %#v", headers)
	}
	if _, ok := headers["x-api-key"]; ok {
		t.Fatalf("HTTP result leaked X-API-Key: %#v", headers)
	}
	if values, ok := headers["x-request-id"].([]string); !ok || len(values) != 1 || values[0] != "request-123" {
		t.Fatalf("HTTP safe headers = %#v", headers)
	}
}

func TestHTTPExecutorReturnsResponseLargerThanSQLiteInlineLimit(t *testing.T) {
	payload := strings.Repeat("h", MaxInlineWorkflowJSONBytes+128)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{"payload": payload})
	}))
	defer server.Close()

	registry, err := NewBuiltinExecutorRegistry(BuiltinExecutorDependencies{HTTPClient: server.Client()})
	if err != nil {
		t.Fatalf("NewBuiltinExecutorRegistry error = %v", err)
	}
	executor, _ := registry.Lookup(NodeTypeHTTP, DefaultNodeVersion)
	result, err := executor.Execute(context.Background(), NodeExecutionRequest{
		Run: WorkflowRun{ID: "run-large-http"}, Node: NodeSpec{ID: "http", Type: NodeTypeHTTP, Version: DefaultNodeVersion},
		Config: map[string]any{"url": server.URL}, IdempotencyKey: "run-large-http/http",
	})
	if err != nil {
		t.Fatalf("HTTP Execute error = %v", err)
	}
	body, ok := result.Output.(map[string]any)["body"].(map[string]any)
	if !ok || body["payload"] != payload || len(result.RawOutput) <= MaxInlineWorkflowJSONBytes {
		t.Fatalf("HTTP result body type=%T raw length=%d", result.Output.(map[string]any)["body"], len(result.RawOutput))
	}
}

type actionProviderFunc func(context.Context, ActionRequest) (any, error)

func (f actionProviderFunc) ExecuteAction(ctx context.Context, request ActionRequest) (any, error) {
	return f(ctx, request)
}

func TestActionExecutorUsesRegisteredProvider(t *testing.T) {
	actions := NewActionRegistry()
	if err := actions.Register("notify", actionProviderFunc(func(_ context.Context, request ActionRequest) (any, error) {
		return map[string]any{"action": request.Action, "key": request.IdempotencyKey, "input": request.Input}, nil
	})); err != nil {
		t.Fatalf("Register action error = %v", err)
	}
	registry, err := NewBuiltinExecutorRegistry(BuiltinExecutorDependencies{Actions: actions})
	if err != nil {
		t.Fatalf("NewBuiltinExecutorRegistry error = %v", err)
	}
	executor, _ := registry.Lookup(NodeTypeAction, DefaultNodeVersion)
	result, err := executor.Execute(context.Background(), NodeExecutionRequest{
		Config:         map[string]any{"provider": "notify", "action": "send"},
		Input:          map[string]any{"text": "alert"},
		ExecutionID:    "attempt-1",
		IdempotencyKey: "run-1/notify",
	})
	if err != nil {
		t.Fatalf("Action Execute error = %v", err)
	}
	encoded, _ := json.Marshal(result.Output)
	if string(encoded) != `{"action":"send","input":{"text":"alert"},"key":"run-1/notify"}` {
		t.Fatalf("Action output = %s", encoded)
	}
}

type agentInvokerFunc func(context.Context, AgentInvocationRequest) (AgentInvocationResult, error)

func (f agentInvokerFunc) InvokeAgent(ctx context.Context, request AgentInvocationRequest) (AgentInvocationResult, error) {
	return f(ctx, request)
}

func TestAgentExecutorPrefersStructuredResult(t *testing.T) {
	registry, err := NewBuiltinExecutorRegistry(BuiltinExecutorDependencies{
		Agents: agentInvokerFunc(func(_ context.Context, request AgentInvocationRequest) (AgentInvocationResult, error) {
			if request.AgentDefinitionID != "analyst" || request.Prompt != "analyze this" {
				t.Fatalf("agent request = %#v", request)
			}
			return AgentInvocationResult{
				Text:          `{"risk":"high"}`,
				JSON:          map[string]any{"risk": "high"},
				SandboxID:     "sandbox-1",
				CellID:        "cell-1",
				AgentThreadID: "thread-1",
			}, nil
		}),
	})
	if err != nil {
		t.Fatalf("NewBuiltinExecutorRegistry error = %v", err)
	}
	executor, _ := registry.Lookup(NodeTypeAgent, DefaultNodeVersion)
	result, err := executor.Execute(context.Background(), NodeExecutionRequest{
		Run:    WorkflowRun{ID: "run-1"},
		Node:   NodeSpec{ID: "analyze", Type: NodeTypeAgent, Version: DefaultNodeVersion},
		Config: map[string]any{"agent_definition_id": "analyst", "prompt": "fallback"},
		Input:  map[string]any{"prompt": "analyze this"},
	})
	if err != nil {
		t.Fatalf("Agent Execute error = %v", err)
	}
	if result.Output.(map[string]any)["risk"] != "high" || result.SandboxID != "sandbox-1" || result.AgentThread != "thread-1" {
		t.Fatalf("Agent result = %#v", result)
	}
}
