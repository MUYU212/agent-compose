package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"agent-compose/pkg/execution"
	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workflows"
)

type WorkflowFrozenAgentResolver interface {
	ResolveWorkflowAgentDefinition(context.Context, string, string) (domain.AgentDefinition, error)
}

type WorkflowRunReader interface {
	GetWorkflowRun(context.Context, string) (workflows.WorkflowRun, error)
}

// WorkflowRunFrozenAgentResolver reads the immutable definition snapshot stored
// with a run. It intentionally has no live-definition fallback.
type WorkflowRunFrozenAgentResolver struct {
	Runs WorkflowRunReader
}

func NewWorkflowRunFrozenAgentResolver(runs WorkflowRunReader) *WorkflowRunFrozenAgentResolver {
	return &WorkflowRunFrozenAgentResolver{Runs: runs}
}

func (r *WorkflowRunFrozenAgentResolver) ResolveWorkflowAgentDefinition(ctx context.Context, runID, agentDefinitionID string) (domain.AgentDefinition, error) {
	if r == nil || r.Runs == nil {
		return domain.AgentDefinition{}, fmt.Errorf("workflow run store is unavailable")
	}
	runID = strings.TrimSpace(runID)
	agentDefinitionID = strings.TrimSpace(agentDefinitionID)
	if runID == "" || agentDefinitionID == "" {
		return domain.AgentDefinition{}, fmt.Errorf("workflow run and agent definition ids are required")
	}
	run, err := r.Runs.GetWorkflowRun(ctx, runID)
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	definition, err := workflowFrozenAgentFromJSON(run.FrozenAgentsJSON, agentDefinitionID)
	if err != nil {
		return domain.AgentDefinition{}, fmt.Errorf("resolve frozen agent %s for workflow run %s: %w", agentDefinitionID, runID, err)
	}
	return definition, nil
}

type WorkflowAgentExecution interface {
	ExecuteWorkflowAgentRequest(context.Context, *domain.Sandbox, execution.ExecuteAgentRequest, domain.AgentDefinition) (domain.NotebookCell, error)
}

type WorkflowAgentInvoker struct {
	Agents    WorkflowFrozenAgentResolver
	Sandboxes WorkflowSandboxEnsurer
	Executor  WorkflowAgentExecution
}

func NewWorkflowAgentInvoker(agents WorkflowFrozenAgentResolver, sandboxes WorkflowSandboxEnsurer, executor WorkflowAgentExecution) *WorkflowAgentInvoker {
	return &WorkflowAgentInvoker{Agents: agents, Sandboxes: sandboxes, Executor: executor}
}

func (i *WorkflowAgentInvoker) InvokeAgent(ctx context.Context, request workflows.AgentInvocationRequest) (workflows.AgentInvocationResult, error) {
	if i == nil || i.Agents == nil || i.Sandboxes == nil || i.Executor == nil {
		return workflows.AgentInvocationResult{}, fmt.Errorf("workflow agent invoker is not configured")
	}
	request.AgentDefinitionID = strings.TrimSpace(request.AgentDefinitionID)
	request.RunID = strings.TrimSpace(request.RunID)
	request.NodeID = strings.TrimSpace(request.NodeID)
	if request.AgentDefinitionID == "" || request.RunID == "" || request.NodeID == "" {
		return workflows.AgentInvocationResult{}, fmt.Errorf("workflow agent invocation requires agent, run, and node ids")
	}
	ctx, cancel := workflowInvocationContext(ctx, request.Timeout)
	defer cancel()
	definition, err := i.Agents.ResolveWorkflowAgentDefinition(ctx, request.RunID, request.AgentDefinitionID)
	if err != nil {
		return workflows.AgentInvocationResult{}, err
	}
	if !definition.Enabled {
		return workflows.AgentInvocationResult{}, fmt.Errorf("frozen workflow agent definition %s is disabled", definition.ID)
	}
	sandbox, err := i.Sandboxes.EnsureWorkflowSandbox(ctx, WorkflowSandboxRequest{
		RunID: request.RunID, NodeID: request.NodeID, SandboxGroup: request.SandboxGroup, AgentDefinition: &definition,
	})
	if err != nil {
		return workflows.AgentInvocationResult{}, err
	}
	cell, err := i.Executor.ExecuteWorkflowAgentRequest(ctx, sandbox, execution.ExecuteAgentRequest{
		Agent:             definition.Provider,
		AgentDefinitionID: definition.ID,
		Model:             definition.Model,
		ProviderEnvItems:  workflowAgentExecutionEnv(sandbox, request),
		RunID:             request.RunID,
		Message:           request.Prompt,
		Timeout:           request.Timeout,
		OutputSchemaJSON:  request.OutputSchemaJSON,
	}, definition)
	text := firstNonEmpty(strings.TrimSpace(cell.Output), strings.TrimSpace(cell.Stdout))
	structured, structureErr := workflowDecodeStructuredOutput(text, request.OutputSchemaJSON)
	result := workflows.AgentInvocationResult{
		Text:          text,
		JSON:          structured,
		SandboxID:     sandbox.Summary.ID,
		CellID:        cell.ID,
		AgentThreadID: cell.AgentThreadID,
		Artifacts: workflowCellArtifacts(sandbox, cell.ID, request.ExecutionID, map[string]string{
			"stdout": "stdout.txt", "stderr": "stderr.txt", "output": "output.txt", "agent_thread": "agent-thread.json",
		}),
	}
	if err != nil {
		return result, err
	}
	if structureErr != nil {
		return result, structureErr
	}
	if !cell.Success {
		return result, fmt.Errorf("workflow agent %s failed with exit code %d", definition.ID, cell.ExitCode)
	}
	return result, nil
}

// ExecuteWorkflowAgentRequest injects the run-frozen AgentDefinition into a
// per-call AgentRunner clone. Normal Agent/Loader call paths retain their live
// definition resolver and are unaffected.
func (e *AgentExecutor) ExecuteWorkflowAgentRequest(ctx context.Context, sandbox *domain.Sandbox, request execution.ExecuteAgentRequest, definition domain.AgentDefinition) (domain.NotebookCell, error) {
	if e == nil || e.runner == nil {
		return domain.NotebookCell{}, fmt.Errorf("agent executor is unavailable")
	}
	runner := *e.runner
	runner.agents = workflowSingleAgentDefinitionStore{definition: definition}
	executor := *e
	executor.runner = &runner
	cell, _, _, err := executor.ExecuteAgentRequest(ctx, sandbox, request)
	return cell, err
}

type workflowSingleAgentDefinitionStore struct {
	definition domain.AgentDefinition
}

func (s workflowSingleAgentDefinitionStore) GetAgentDefinition(_ context.Context, id string) (domain.AgentDefinition, error) {
	if strings.TrimSpace(id) != s.definition.ID {
		return domain.AgentDefinition{}, domain.ResourceError(domain.ErrNotFound, "frozen agent definition", id, "frozen agent definition not found", nil)
	}
	return s.definition, nil
}

func workflowFrozenAgentFromJSON(raw, agentDefinitionID string) (domain.AgentDefinition, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return domain.AgentDefinition{}, fmt.Errorf("run does not contain frozen agent definitions")
	}
	var payload any
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return domain.AgentDefinition{}, fmt.Errorf("decode frozen agent definitions: %w", err)
	}
	definition, ok, err := findWorkflowFrozenAgent(payload, strings.TrimSpace(agentDefinitionID))
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	if !ok {
		return domain.AgentDefinition{}, domain.ResourceError(domain.ErrNotFound, "frozen agent definition", agentDefinitionID, "frozen agent definition not found", nil)
	}
	definition, err = domain.NormalizeAgentDefinition(definition, false)
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	if definition.ID != strings.TrimSpace(agentDefinitionID) {
		return domain.AgentDefinition{}, fmt.Errorf("frozen agent id %q does not match requested id %q", definition.ID, agentDefinitionID)
	}
	return definition, nil
}

func findWorkflowFrozenAgent(payload any, agentDefinitionID string) (domain.AgentDefinition, bool, error) {
	switch value := payload.(type) {
	case map[string]any:
		if nested, ok := value["agents"]; ok {
			if definition, found, err := findWorkflowFrozenAgent(nested, agentDefinitionID); found || err != nil {
				return definition, found, err
			}
		}
		if candidate, ok := value[agentDefinitionID]; ok {
			definition, err := decodeWorkflowFrozenAgent(candidate, agentDefinitionID)
			return definition, err == nil, err
		}
		if id, _ := value["id"].(string); strings.TrimSpace(id) == agentDefinitionID {
			definition, err := decodeWorkflowFrozenAgent(value, agentDefinitionID)
			return definition, err == nil, err
		}
		for key, candidate := range value {
			if key == "agents" || key == agentDefinitionID {
				continue
			}
			switch candidate.(type) {
			case map[string]any, []any:
				if definition, found, nestedErr := findWorkflowFrozenAgent(candidate, agentDefinitionID); found || nestedErr != nil {
					return definition, found, nestedErr
				}
			}
		}
	case []any:
		for _, candidate := range value {
			definition, err := decodeWorkflowFrozenAgent(candidate, "")
			if err != nil {
				return domain.AgentDefinition{}, false, err
			}
			if definition.ID == agentDefinitionID {
				return definition, true, nil
			}
		}
	}
	return domain.AgentDefinition{}, false, nil
}

func decodeWorkflowFrozenAgent(value any, defaultID string) (domain.AgentDefinition, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	var definition domain.AgentDefinition
	if err := json.Unmarshal(encoded, &definition); err != nil {
		return domain.AgentDefinition{}, err
	}
	if definition.ID == "" {
		definition.ID = strings.TrimSpace(defaultID)
	}
	return definition, nil
}

func workflowAgentExecutionEnv(sandbox *domain.Sandbox, request workflows.AgentInvocationRequest) []domain.SandboxEnvVar {
	items := append([]domain.SandboxEnvVar(nil), sandbox.ProviderEnvItems...)
	items = domain.MergeEnvItems(items, []domain.SandboxEnvVar{
		{Name: "AGENT_COMPOSE_WORKFLOW_RUN_ID", Value: request.RunID},
		{Name: "AGENT_COMPOSE_WORKFLOW_NODE_ID", Value: request.NodeID},
		{Name: "AGENT_COMPOSE_WORKFLOW_EXECUTION_ID", Value: request.ExecutionID},
		{Name: "AGENT_COMPOSE_WORKFLOW_IDEMPOTENCY_KEY", Value: request.IdempotencyKey},
	})
	return items
}

func workflowInvocationContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

func workflowDecodeStructuredOutput(text, outputSchemaJSON string) (any, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		if strings.TrimSpace(outputSchemaJSON) != "" {
			return nil, fmt.Errorf("structured workflow output is empty")
		}
		return nil, nil
	}
	var value any
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		if strings.TrimSpace(outputSchemaJSON) != "" {
			return nil, fmt.Errorf("decode structured workflow output: %w", err)
		}
		return nil, nil
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if strings.TrimSpace(outputSchemaJSON) != "" {
			if err == nil {
				return nil, fmt.Errorf("decode structured workflow output: multiple JSON values")
			}
			return nil, fmt.Errorf("decode structured workflow output: %w", err)
		}
		return nil, nil
	}
	return value, nil
}

var _ workflows.AgentInvoker = (*WorkflowAgentInvoker)(nil)
var _ WorkflowAgentExecution = (*AgentExecutor)(nil)
