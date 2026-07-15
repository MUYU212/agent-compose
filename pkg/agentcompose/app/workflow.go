package app

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/samber/do/v2"

	"agent-compose/pkg/agentcompose/adapters"
	"agent-compose/pkg/capabilities"
	appconfig "agent-compose/pkg/config"
	"agent-compose/pkg/sessions"
	"agent-compose/pkg/storage/configstore"
	"agent-compose/pkg/storage/sessionstore"
	"agent-compose/pkg/volumes"
	"agent-compose/pkg/workflows"
)

// Workflow dependencies live in this file instead of app.go so the workflow
// service graph stays easy to audit as the runtime grows independently from
// ProjectRun and Loader execution.
func NewWorkflowCatalog(do.Injector) (*workflows.NodeCatalog, error) {
	return workflows.NewBuiltinNodeCatalog(), nil
}

func NewWorkflowEventHub(do.Injector) (*workflows.EventHub, error) {
	return workflows.NewEventHub(), nil
}

func NewWorkflowExpressionEnvironment(do.Injector) (*workflows.ExpressionEnvironment, error) {
	return workflows.NewExpressionEnvironment()
}

func NewWorkflowCapabilityActionProvider(di do.Injector) (*adapters.WorkflowCapabilityActionProvider, error) {
	return adapters.NewWorkflowCapabilityActionProvider(
		do.MustInvoke[capabilities.Provider](di),
		do.MustInvoke[*configstore.ConfigStore](di),
		&http.Client{Timeout: 30 * time.Second},
	), nil
}

func NewWorkflowActionRegistry(di do.Injector) (*workflows.ActionRegistry, error) {
	registry := workflows.NewActionRegistry()
	provider := do.MustInvoke[*adapters.WorkflowCapabilityActionProvider](di)

	// Discover enabled providers during application composition. The gateway is
	// optional, so a transient discovery failure must not make unrelated APIs
	// unavailable; the failure is visible and a daemon restart retries it.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := adapters.RegisterWorkflowCapabilityActionProviders(ctx, registry, provider); err != nil {
		slog.Warn("failed to register workflow capability action providers", "error", err)
	}
	return registry, nil
}

func NewWorkflowDefinitionService(di do.Injector) (*workflows.DefinitionService, error) {
	return workflows.NewDefinitionService(
		do.MustInvoke[*configstore.ConfigStore](di),
		do.MustInvoke[*workflows.NodeCatalog](di),
		do.MustInvoke[*workflows.ActionRegistry](di),
	)
}

func NewWorkflowArtifactStore(di do.Injector) (*workflows.ArtifactStore, error) {
	return workflows.NewArtifactStore(do.MustInvoke[*appconfig.Config](di).DataRoot)
}

func NewWorkflowSandboxManager(di do.Injector) (*adapters.WorkflowSandboxManager, error) {
	return adapters.NewWorkflowSandboxManager(
		do.MustInvoke[*appconfig.Config](di),
		do.MustInvoke[*sessionstore.Store](di),
		do.MustInvoke[*configstore.ConfigStore](di),
		do.MustInvoke[*adapters.SandboxDriver](di),
		do.MustInvoke[capabilities.Provider](di),
		do.MustInvoke[*volumes.Manager](di),
		do.MustInvoke[*sessions.StreamBroker](di),
		do.MustInvoke[*adapters.CapabilitySandboxResolver](di),
	), nil
}

func NewWorkflowFrozenAgentResolver(di do.Injector) (*adapters.WorkflowRunFrozenAgentResolver, error) {
	return adapters.NewWorkflowRunFrozenAgentResolver(do.MustInvoke[*configstore.ConfigStore](di)), nil
}

func NewWorkflowAgentInvoker(di do.Injector) (*adapters.WorkflowAgentInvoker, error) {
	return adapters.NewWorkflowAgentInvoker(
		do.MustInvoke[*adapters.WorkflowRunFrozenAgentResolver](di),
		do.MustInvoke[*adapters.WorkflowSandboxManager](di),
		do.MustInvoke[*adapters.AgentExecutor](di),
	), nil
}

func NewWorkflowCommandInvoker(di do.Injector) (*adapters.WorkflowCommandInvoker, error) {
	return adapters.NewWorkflowCommandInvoker(
		do.MustInvoke[*adapters.WorkflowSandboxManager](di),
		do.MustInvoke[*adapters.LoaderCommandExecutor](di),
	), nil
}

func NewWorkflowLLMInvoker(di do.Injector) (*adapters.WorkflowLLMInvoker, error) {
	return adapters.NewWorkflowLLMInvoker(do.MustInvoke[*adapters.LLMClient](di)), nil
}

func NewWorkflowEventPublisher(di do.Injector) (*adapters.WorkflowEventPublisher, error) {
	return adapters.NewWorkflowEventPublisher(do.MustInvoke[*configstore.ConfigStore](di)), nil
}

func NewWorkflowExecutorRegistry(di do.Injector) (*workflows.ExecutorRegistry, error) {
	return workflows.NewBuiltinExecutorRegistry(workflows.BuiltinExecutorDependencies{
		Expressions: do.MustInvoke[*workflows.ExpressionEnvironment](di),
		Agents:      do.MustInvoke[*adapters.WorkflowAgentInvoker](di),
		Commands:    do.MustInvoke[*adapters.WorkflowCommandInvoker](di),
		LLM:         do.MustInvoke[*adapters.WorkflowLLMInvoker](di),
		Actions:     do.MustInvoke[*workflows.ActionRegistry](di),
		Events:      do.MustInvoke[*adapters.WorkflowEventPublisher](di),
	})
}

func NewWorkflowController(di do.Injector) (*workflows.Controller, error) {
	return workflows.NewController(
		do.MustInvoke[*configstore.ConfigStore](di),
		do.MustInvoke[*workflows.ExecutorRegistry](di),
		do.MustInvoke[*workflows.NodeCatalog](di),
		do.MustInvoke[*workflows.ExpressionEnvironment](di),
		do.MustInvoke[*workflows.ArtifactStore](di),
		do.MustInvoke[*workflows.EventHub](di),
		do.MustInvoke[*adapters.WorkflowSandboxManager](di),
		workflows.ControllerConfig{},
	)
}

func NewWorkflowScheduler(di do.Injector) (*workflows.WorkflowScheduler, error) {
	return workflows.NewWorkflowScheduler(
		do.MustInvoke[*configstore.ConfigStore](di),
		do.MustInvoke[*workflows.Controller](di),
		workflows.SchedulerConfig{},
	)
}
