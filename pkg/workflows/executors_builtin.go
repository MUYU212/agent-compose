package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const (
	defaultCommandOutputLimit    = int64(MaxInlineWorkflowJSONBytes)
	maxWorkflowHTTPResponseBytes = int64(64 << 20)
)

type BuiltinExecutorDependencies struct {
	Expressions *ExpressionEnvironment
	Agents      AgentInvoker
	Commands    CommandInvoker
	LLM         LLMInvoker
	Actions     *ActionRegistry
	Events      EventPublisher
	HTTPClient  *http.Client
}

func NewBuiltinExecutorRegistry(deps BuiltinExecutorDependencies) (*ExecutorRegistry, error) {
	if deps.Expressions == nil {
		var err error
		deps.Expressions, err = NewExpressionEnvironment()
		if err != nil {
			return nil, err
		}
	}
	if deps.Actions == nil {
		deps.Actions = NewActionRegistry()
	}
	if deps.HTTPClient == nil {
		deps.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	registry := NewExecutorRegistry()
	registrations := map[NodeType]NodeExecutor{
		NodeTypeManual:        passthroughExecutor(),
		NodeTypeCron:          passthroughExecutor(),
		NodeTypeInterval:      passthroughExecutor(),
		NodeTypeWebhook:       passthroughExecutor(),
		NodeTypeEvent:         passthroughExecutor(),
		NodeTypeCondition:     conditionExecutor(deps.Expressions),
		NodeTypeJSONTransform: transformExecutor(deps.Expressions),
		NodeTypeLog:           logExecutor(),
		NodeTypeHTTP:          httpExecutor(deps.HTTPClient),
		NodeTypeAction:        actionExecutor(deps.Actions),
		NodeTypeCapability:    actionExecutor(deps.Actions),
		NodeTypePublishEvent:  publishEventExecutor(deps.Events),
		NodeTypeAgent:         agentExecutor(deps.Agents),
		NodeTypeCommand:       commandExecutor(deps.Commands, "command"),
		NodeTypeShell:         commandExecutor(deps.Commands, "shell"),
		NodeTypeLLM:           llmExecutor(deps.LLM),
	}
	for nodeType, executor := range registrations {
		if err := registry.Register(nodeType, DefaultNodeVersion, executor); err != nil {
			return nil, err
		}
	}
	return registry, nil
}

func passthroughExecutor() NodeExecutor {
	return NodeExecutorFunc(func(_ context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		return NodeExecutionResult{Output: request.Input}, nil
	})
}

func conditionExecutor(expressions *ExpressionEnvironment) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		source := configString(request.Config, "expression")
		compiled, err := expressions.CompileBoolean(source)
		if err != nil {
			return NodeExecutionResult{}, err
		}
		result, err := compiled.EvaluateBool(ctx, expressionContextForRequest(request))
		if err != nil {
			return NodeExecutionResult{}, err
		}
		return NodeExecutionResult{Output: map[string]any{"result": result}}, nil
	})
}

func transformExecutor(expressions *ExpressionEnvironment) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		compiled, err := expressions.CompileValue(configString(request.Config, "expression"))
		if err != nil {
			return NodeExecutionResult{}, err
		}
		result, err := compiled.Evaluate(ctx, expressionContextForRequest(request))
		if err != nil {
			return NodeExecutionResult{}, err
		}
		return NodeExecutionResult{Output: result}, nil
	})
}

func logExecutor() NodeExecutor {
	return NodeExecutorFunc(func(_ context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		level := strings.ToLower(configString(request.Config, "level"))
		message := configString(request.Config, "message")
		if message == "" {
			message = fmt.Sprint(request.Input)
		}
		attributes := []any{"workflow_run_id", request.Run.ID, "node_id", request.Node.ID, "input", request.Input}
		switch level {
		case "debug":
			slog.Debug(message, attributes...)
		case "warn", "warning":
			slog.Warn(message, attributes...)
		case "error":
			slog.Error(message, attributes...)
		default:
			slog.Info(message, attributes...)
		}
		return NodeExecutionResult{Output: request.Input}, nil
	})
}

func httpExecutor(client *http.Client) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		method := strings.ToUpper(configString(request.Config, "method"))
		if method == "" {
			method = http.MethodGet
		}
		url := configString(request.Config, "url")
		bodyValue := request.Config["body"]
		if inputMap, ok := request.Input.(map[string]any); ok {
			if value, ok := inputMap["url"].(string); ok && strings.TrimSpace(value) != "" {
				url = strings.TrimSpace(value)
			}
			if value, ok := inputMap["body"]; ok {
				bodyValue = value
			}
		}
		var body io.Reader
		if bodyValue != nil {
			encoded, err := json.Marshal(bodyValue)
			if err != nil {
				return NodeExecutionResult{}, fmt.Errorf("encode HTTP workflow node body: %w", err)
			}
			body = bytes.NewReader(encoded)
		}
		httpRequest, err := http.NewRequestWithContext(ctx, method, url, body)
		if err != nil {
			return NodeExecutionResult{}, err
		}
		for name, value := range configStringMap(request.Config, "headers") {
			httpRequest.Header.Set(name, value)
		}
		if bodyValue != nil && httpRequest.Header.Get("Content-Type") == "" {
			httpRequest.Header.Set("Content-Type", "application/json")
		}
		httpRequest.Header.Set("Idempotency-Key", request.IdempotencyKey)
		response, err := client.Do(httpRequest)
		if err != nil {
			return NodeExecutionResult{}, err
		}
		defer func() { _ = response.Body.Close() }()
		limited := io.LimitReader(response.Body, maxWorkflowHTTPResponseBytes+1)
		responseBody, err := io.ReadAll(limited)
		if err != nil {
			return NodeExecutionResult{}, err
		}
		if int64(len(responseBody)) > maxWorkflowHTTPResponseBytes {
			return NodeExecutionResult{}, fmt.Errorf("HTTP workflow node response exceeds %d bytes", maxWorkflowHTTPResponseBytes)
		}
		var decoded any
		if len(bytes.TrimSpace(responseBody)) > 0 && json.Unmarshal(responseBody, &decoded) != nil {
			decoded = string(responseBody)
		}
		output := map[string]any{
			"status":      response.StatusCode,
			"status_text": response.Status,
			"headers":     responseHeaders(response.Header),
			"body":        decoded,
		}
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			return NodeExecutionResult{Output: output, RawOutput: string(responseBody)}, fmt.Errorf("HTTP workflow node returned %s", response.Status)
		}
		return NodeExecutionResult{Output: output, RawOutput: string(responseBody)}, nil
	})
}

func actionExecutor(actions *ActionRegistry) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		providerName := configString(request.Config, "provider")
		if providerName == "" {
			providerName = configString(request.Config, "capability_id")
		}
		actionName := configString(request.Config, "action")
		if actionName == "" {
			actionName = configString(request.Config, "operation")
		}
		provider, ok := actions.Lookup(providerName)
		if !ok {
			return NodeExecutionResult{}, fmt.Errorf("workflow action provider %q is not registered", providerName)
		}
		output, err := provider.ExecuteAction(ctx, ActionRequest{
			Provider:       providerName,
			Action:         actionName,
			Input:          request.Input,
			Config:         request.Config,
			ExecutionID:    request.ExecutionID,
			IdempotencyKey: request.IdempotencyKey,
		})
		return NodeExecutionResult{Output: output}, err
	})
}

func publishEventExecutor(publisher EventPublisher) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		if publisher == nil {
			return NodeExecutionResult{}, fmt.Errorf("workflow event publisher is unavailable")
		}
		payload := map[string]any{"input": request.Input}
		if configured, ok := request.Config["payload"].(map[string]any); ok {
			payload = configured
		}
		published, err := publisher.PublishWorkflowEvent(ctx, EventPublishRequest{
			Topic:          configString(request.Config, "topic"),
			Payload:        payload,
			CorrelationID:  request.Run.CorrelationID,
			ParentRunID:    request.Run.ID,
			ChainDepth:     request.Run.EventChainDepth + 1,
			IdempotencyKey: request.IdempotencyKey,
		})
		return NodeExecutionResult{Output: published}, err
	})
}

func agentExecutor(invoker AgentInvoker) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		if invoker == nil {
			return NodeExecutionResult{}, fmt.Errorf("workflow agent executor is unavailable")
		}
		prompt := configString(request.Config, "prompt")
		if inputMap, ok := request.Input.(map[string]any); ok {
			if value, ok := inputMap["prompt"].(string); ok && strings.TrimSpace(value) != "" {
				prompt = strings.TrimSpace(value)
			}
		}
		if prompt == "" {
			prompt = fmt.Sprint(request.Input)
		}
		result, err := invoker.InvokeAgent(ctx, AgentInvocationRequest{
			AgentDefinitionID: configString(request.Config, "agent_definition_id"),
			Prompt:            prompt,
			OutputSchemaJSON:  configJSON(request.Config, "output_schema"),
			Timeout:           time.Duration(request.Node.TimeoutMs) * time.Millisecond,
			SandboxGroup:      request.Node.SandboxGroup,
			RunID:             request.Run.ID,
			NodeID:            request.Node.ID,
			ExecutionID:       request.ExecutionID,
			IdempotencyKey:    request.IdempotencyKey,
		})
		output := result.JSON
		if output == nil {
			output = map[string]any{"text": result.Text}
		}
		return NodeExecutionResult{
			Output:      output,
			RawOutput:   result.Text,
			SandboxID:   result.SandboxID,
			CellID:      result.CellID,
			AgentThread: result.AgentThreadID,
			Artifacts:   result.Artifacts,
		}, err
	})
}

func commandExecutor(invoker CommandInvoker, mode string) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		if invoker == nil {
			return NodeExecutionResult{}, fmt.Errorf("workflow command executor is unavailable")
		}
		commandRequest := CommandInvocationRequest{
			Mode:           mode,
			Command:        configString(request.Config, "command"),
			Script:         configString(request.Config, "script"),
			Args:           configStringSlice(request.Config, "args"),
			Cwd:            configString(request.Config, "cwd"),
			Env:            configStringMap(request.Config, "env"),
			Timeout:        time.Duration(request.Node.TimeoutMs) * time.Millisecond,
			SandboxGroup:   request.Node.SandboxGroup,
			RunID:          request.Run.ID,
			NodeID:         request.Node.ID,
			ExecutionID:    request.ExecutionID,
			IdempotencyKey: request.IdempotencyKey,
			MaxOutputBytes: defaultCommandOutputLimit,
		}
		result, err := invoker.InvokeCommand(ctx, commandRequest)
		output := map[string]any{
			"stdout":    result.Stdout,
			"stderr":    result.Stderr,
			"output":    result.Output,
			"exit_code": result.ExitCode,
			"success":   result.Success,
		}
		if err == nil && !result.Success {
			err = fmt.Errorf("workflow command exited with code %d", result.ExitCode)
		}
		return NodeExecutionResult{Output: output, RawOutput: result.Output, SandboxID: result.SandboxID, CellID: result.CellID, Artifacts: result.Artifacts}, err
	})
}

func llmExecutor(invoker LLMInvoker) NodeExecutor {
	return NodeExecutorFunc(func(ctx context.Context, request NodeExecutionRequest) (NodeExecutionResult, error) {
		if invoker == nil {
			return NodeExecutionResult{}, fmt.Errorf("workflow LLM executor is unavailable")
		}
		prompt := configString(request.Config, "prompt")
		if inputMap, ok := request.Input.(map[string]any); ok {
			if value, ok := inputMap["prompt"].(string); ok && strings.TrimSpace(value) != "" {
				prompt = strings.TrimSpace(value)
			}
		}
		if prompt == "" {
			prompt = fmt.Sprint(request.Input)
		}
		result, err := invoker.InvokeLLM(ctx, LLMInvocationRequest{
			Prompt:           prompt,
			Model:            configString(request.Config, "model"),
			OutputSchemaJSON: configJSON(request.Config, "output_schema"),
			Timeout:          time.Duration(request.Node.TimeoutMs) * time.Millisecond,
			ExecutionID:      request.ExecutionID,
		})
		output := result.JSON
		if output == nil {
			output = map[string]any{"text": result.Text, "model": result.Model, "response_id": result.ResponseID}
		}
		return NodeExecutionResult{Output: output, RawOutput: result.Text}, err
	})
}

func expressionContextForRequest(request NodeExecutionRequest) ExpressionContext {
	contextValues := request.ExpressionContext
	if contextValues.Trigger == nil {
		contextValues.Trigger = map[string]any{"input": request.Input}
	}
	if contextValues.Workflow == nil {
		contextValues.Workflow = map[string]any{"id": request.Run.WorkflowID, "revision": request.Run.Revision}
	}
	if contextValues.Run == nil {
		contextValues.Run = map[string]any{"id": request.Run.ID, "status": request.Run.Status}
	}
	if inputMap, ok := request.Input.(map[string]any); ok {
		if nodes, ok := inputMap["nodes"].(map[string]any); ok && contextValues.Nodes == nil {
			contextValues.Nodes = nodes
		}
		if trigger, ok := inputMap["trigger"]; ok && contextValues.Trigger == nil {
			contextValues.Trigger = trigger
		}
	}
	if contextValues.Nodes == nil {
		contextValues.Nodes = map[string]any{}
	}
	return contextValues
}

func configString(config map[string]any, key string) string {
	value, _ := config[key].(string)
	return strings.TrimSpace(value)
}

func configStringSlice(config map[string]any, key string) []string {
	raw, ok := config[key].([]any)
	if !ok {
		if typed, ok := config[key].([]string); ok {
			return append([]string(nil), typed...)
		}
		return nil
	}
	values := make([]string, 0, len(raw))
	for _, value := range raw {
		if text, ok := value.(string); ok {
			values = append(values, text)
		}
	}
	return values
}

func configStringMap(config map[string]any, key string) map[string]string {
	raw, ok := config[key].(map[string]any)
	if !ok {
		if typed, ok := config[key].(map[string]string); ok {
			return typed
		}
		return nil
	}
	values := make(map[string]string, len(raw))
	for name, value := range raw {
		if text, ok := value.(string); ok {
			values[name] = text
		}
	}
	return values
}

func configJSON(config map[string]any, key string) string {
	value, ok := config[key]
	if !ok || value == nil {
		return ""
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	return string(encoded)
}

func responseHeaders(headers http.Header) map[string]any {
	// Workflow results are persisted and returned through the public API. Keep
	// only operationally useful response metadata so cookies, authorization
	// challenges, API keys, and provider-specific secret headers never become
	// durable node output.
	allowed := map[string]struct{}{
		"content-type": {}, "content-length": {}, "etag": {}, "last-modified": {},
		"location": {}, "retry-after": {}, "x-request-id": {}, "x-correlation-id": {},
		"ratelimit-limit": {}, "ratelimit-remaining": {}, "ratelimit-reset": {},
		"x-ratelimit-limit": {}, "x-ratelimit-remaining": {}, "x-ratelimit-reset": {},
	}
	result := make(map[string]any, len(headers))
	for name, values := range headers {
		name = strings.ToLower(strings.TrimSpace(name))
		if _, ok := allowed[name]; !ok {
			continue
		}
		result[name] = append([]string(nil), values...)
	}
	return result
}
