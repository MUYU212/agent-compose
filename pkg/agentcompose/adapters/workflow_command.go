package adapters

import (
	"context"
	"fmt"
	"strings"

	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workflows"
)

type WorkflowCommandExecution interface {
	ExecuteLoaderCommand(context.Context, *domain.Sandbox, domain.LoaderCommandRequest) (domain.LoaderCommandResult, error)
}

type WorkflowCommandInvoker struct {
	Sandboxes WorkflowSandboxEnsurer
	Executor  WorkflowCommandExecution
}

func NewWorkflowCommandInvoker(sandboxes WorkflowSandboxEnsurer, executor WorkflowCommandExecution) *WorkflowCommandInvoker {
	return &WorkflowCommandInvoker{Sandboxes: sandboxes, Executor: executor}
}

func (i *WorkflowCommandInvoker) InvokeCommand(ctx context.Context, request workflows.CommandInvocationRequest) (workflows.CommandInvocationResult, error) {
	if i == nil || i.Sandboxes == nil || i.Executor == nil {
		return workflows.CommandInvocationResult{}, fmt.Errorf("workflow command invoker is not configured")
	}
	request.RunID = strings.TrimSpace(request.RunID)
	request.NodeID = strings.TrimSpace(request.NodeID)
	if request.RunID == "" || request.NodeID == "" {
		return workflows.CommandInvocationResult{}, fmt.Errorf("workflow command invocation requires run and node ids")
	}
	mode := strings.ToLower(strings.TrimSpace(request.Mode))
	if mode == "command" {
		mode = "exec"
	}
	ctx, cancel := workflowInvocationContext(ctx, request.Timeout)
	defer cancel()
	sandbox, err := i.Sandboxes.EnsureWorkflowSandbox(ctx, WorkflowSandboxRequest{
		RunID: request.RunID, NodeID: request.NodeID, SandboxGroup: request.SandboxGroup,
	})
	if err != nil {
		return workflows.CommandInvocationResult{}, err
	}
	env := make(map[string]string, len(request.Env)+4)
	for name, value := range request.Env {
		env[name] = value
	}
	env["AGENT_COMPOSE_WORKFLOW_RUN_ID"] = request.RunID
	env["AGENT_COMPOSE_WORKFLOW_NODE_ID"] = request.NodeID
	env["AGENT_COMPOSE_WORKFLOW_EXECUTION_ID"] = request.ExecutionID
	env["AGENT_COMPOSE_WORKFLOW_IDEMPOTENCY_KEY"] = request.IdempotencyKey
	commandResult, err := i.Executor.ExecuteLoaderCommand(ctx, sandbox, domain.LoaderCommandRequest{
		Mode: mode, Command: request.Command, Args: append([]string(nil), request.Args...), Script: request.Script,
		Cwd: request.Cwd, Env: env, TimeoutMs: request.Timeout.Milliseconds(), MaxOutputBytes: request.MaxOutputBytes,
	})
	truncated := commandResult.StdoutTruncated || commandResult.StderrTruncated || commandResult.OutputTruncated
	result := workflows.CommandInvocationResult{
		Stdout: commandResult.Stdout, Stderr: commandResult.Stderr, Output: commandResult.Output,
		ExitCode: commandResult.ExitCode, Success: commandResult.Success,
		SandboxID: firstNonEmpty(commandResult.SandboxID, sandbox.Summary.ID), CellID: commandResult.CellID,
		Artifacts: workflowArtifactsFromPaths(commandResult.Artifacts, request.ExecutionID, truncated), Truncated: truncated,
	}
	return result, err
}

var _ workflows.CommandInvoker = (*WorkflowCommandInvoker)(nil)
var _ WorkflowCommandExecution = (*LoaderCommandExecutor)(nil)
