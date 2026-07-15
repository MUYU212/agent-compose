package adapters

import (
	"context"
	"fmt"

	"agent-compose/pkg/llms"
	"agent-compose/pkg/workflows"
)

type WorkflowLLMGenerator interface {
	Generate(context.Context, string, string, string) (llms.GenerateResult, error)
}

type WorkflowLLMInvoker struct {
	Client WorkflowLLMGenerator
}

func NewWorkflowLLMInvoker(client WorkflowLLMGenerator) *WorkflowLLMInvoker {
	return &WorkflowLLMInvoker{Client: client}
}

func (i *WorkflowLLMInvoker) InvokeLLM(ctx context.Context, request workflows.LLMInvocationRequest) (workflows.LLMInvocationResult, error) {
	if i == nil || i.Client == nil {
		return workflows.LLMInvocationResult{}, fmt.Errorf("workflow LLM invoker is not configured")
	}
	ctx, cancel := workflowInvocationContext(ctx, request.Timeout)
	defer cancel()
	generated, err := i.Client.Generate(ctx, request.Prompt, request.Model, request.OutputSchemaJSON)
	if err != nil {
		return workflows.LLMInvocationResult{}, err
	}
	structured, err := workflowDecodeStructuredOutput(generated.Text, request.OutputSchemaJSON)
	result := workflows.LLMInvocationResult{
		Text: generated.Text, JSON: structured, Model: generated.Model, ResponseID: generated.ResponseID,
	}
	if err != nil {
		return result, err
	}
	return result, nil
}

var _ workflows.LLMInvoker = (*WorkflowLLMInvoker)(nil)
var _ WorkflowLLMGenerator = (*LLMClient)(nil)
