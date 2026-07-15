package adapters

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"agent-compose/pkg/capabilities"
	appconfig "agent-compose/pkg/config"
	driverpkg "agent-compose/pkg/driver"
	"agent-compose/pkg/llms"
	domain "agent-compose/pkg/model"
	"agent-compose/pkg/sessions"
	"agent-compose/pkg/storage/configstore"
	"agent-compose/pkg/storage/sessionstore"
	"agent-compose/pkg/volumes"
	"agent-compose/pkg/workflows"
	"agent-compose/pkg/workspaces"
)

const workflowSandboxOwnership = "workflow"

type WorkflowSandboxRequest struct {
	RunID           string
	NodeID          string
	SandboxGroup    string
	AgentDefinition *domain.AgentDefinition
}

type WorkflowSandboxEnsurer interface {
	EnsureWorkflowSandbox(context.Context, WorkflowSandboxRequest) (*domain.Sandbox, error)
}

// WorkflowSandboxManager creates workflow-owned sandboxes without fabricating
// Loader resources. Bindings are scoped to one run and either an explicit
// sandbox group or the invoking node, so the default remains node isolation.
type WorkflowSandboxManager struct {
	Config    *appconfig.Config
	Store     *sessionstore.Store
	ConfigDB  *configstore.ConfigStore
	Driver    sessions.SandboxDriver
	Cap       capabilities.Provider
	Volumes   LoaderVolumeResolver
	Streams   *sessions.StreamBroker
	CapTokens *CapabilitySandboxResolver

	locksMu sync.Mutex
	locks   map[string]*workflowSandboxGroupLock
}

type workflowSandboxGroupLock struct {
	mu   sync.Mutex
	refs int
}

func NewWorkflowSandboxManager(
	config *appconfig.Config,
	store *sessionstore.Store,
	configDB *configstore.ConfigStore,
	driver sessions.SandboxDriver,
	capabilitiesProvider capabilities.Provider,
	volumeResolver LoaderVolumeResolver,
	streams *sessions.StreamBroker,
	capTokens *CapabilitySandboxResolver,
) *WorkflowSandboxManager {
	return &WorkflowSandboxManager{
		Config: config, Store: store, ConfigDB: configDB, Driver: driver, Cap: capabilitiesProvider,
		Volumes: volumeResolver, Streams: streams, CapTokens: capTokens,
		locks: make(map[string]*workflowSandboxGroupLock),
	}
}

func (m *WorkflowSandboxManager) EnsureWorkflowSandbox(ctx context.Context, request WorkflowSandboxRequest) (*domain.Sandbox, error) {
	if err := m.validate(); err != nil {
		return nil, err
	}
	request.RunID = strings.TrimSpace(request.RunID)
	request.NodeID = strings.TrimSpace(request.NodeID)
	request.SandboxGroup = strings.TrimSpace(request.SandboxGroup)
	if request.RunID == "" || request.NodeID == "" {
		return nil, fmt.Errorf("workflow sandbox requires run and node ids")
	}
	groupID := workflowSandboxBindingGroup(request.NodeID, request.SandboxGroup)
	unlock := m.lockGroup(request.RunID + "\x00" + groupID)
	defer unlock()

	if binding, err := m.ConfigDB.GetWorkflowSandboxBinding(ctx, request.RunID, groupID); err == nil {
		sandbox, loadErr := m.Store.GetSandbox(ctx, binding.SandboxID)
		if loadErr == nil {
			return m.ensureRunning(ctx, sandbox, request.AgentDefinition)
		}
		if !errors.Is(loadErr, domain.ErrNotFound) && !errors.Is(loadErr, os.ErrNotExist) && !errors.Is(loadErr, context.Canceled) {
			return nil, fmt.Errorf("load workflow sandbox %s: %w", binding.SandboxID, loadErr)
		}
		if errors.Is(loadErr, context.Canceled) {
			return nil, loadErr
		}
		_ = m.ConfigDB.DeleteWorkflowSandboxBinding(context.WithoutCancel(ctx), request.RunID, groupID)
	} else if !errors.Is(err, domain.ErrNotFound) {
		return nil, err
	}

	sandbox, err := m.create(ctx, request, groupID)
	if err != nil {
		return nil, err
	}
	if _, err := m.ConfigDB.UpsertWorkflowSandboxBinding(ctx, workflows.SandboxBinding{
		RunID: request.RunID, GroupID: groupID, SandboxID: sandbox.Summary.ID, Ownership: workflowSandboxOwnership,
	}); err != nil {
		m.stopUnboundSandbox(ctx, sandbox)
		return nil, fmt.Errorf("bind workflow sandbox: %w", err)
	}
	return sandbox, nil
}

func (m *WorkflowSandboxManager) StopWorkflowRunSandboxes(ctx context.Context, runID string) error {
	if err := m.validate(); err != nil {
		return err
	}
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return fmt.Errorf("workflow run id is required")
	}
	bindings, err := m.ConfigDB.ListWorkflowSandboxBindings(ctx, runID)
	if err != nil {
		return err
	}
	stopCtx := context.WithoutCancel(ctx)
	seen := make(map[string]struct{}, len(bindings))
	var joined error
	for _, binding := range bindings {
		if binding.Ownership != workflowSandboxOwnership {
			continue
		}
		if _, ok := seen[binding.SandboxID]; !ok {
			seen[binding.SandboxID] = struct{}{}
			sandbox, loadErr := m.Store.GetSandbox(stopCtx, binding.SandboxID)
			if loadErr != nil && !errors.Is(loadErr, domain.ErrNotFound) && !errors.Is(loadErr, os.ErrNotExist) {
				joined = errors.Join(joined, loadErr)
				continue
			}
			if sandbox != nil && sandbox.Summary.VMStatus == domain.VMStatusRunning {
				if stopErr := m.Driver.StopSandboxVM(stopCtx, sandbox); stopErr != nil {
					joined = errors.Join(joined, stopErr)
					continue
				}
				sandbox.Summary.VMStatus = domain.VMStatusStopped
				if updateErr := m.Store.UpdateSandbox(stopCtx, sandbox); updateErr != nil {
					joined = errors.Join(joined, updateErr)
					continue
				}
				m.publishSandboxUpdated(&sandbox.Summary)
				m.publishEvent(stopCtx, sandbox.Summary.ID, domain.SandboxEvent{
					ID: uuid.NewString(), Type: "sandbox.stopped", Level: "info", Message: "workflow sandbox stopped", CreatedAt: time.Now().UTC(),
				})
			}
			if m.CapTokens != nil {
				m.CapTokens.RevokeSandbox(binding.SandboxID)
			}
		}
		if deleteErr := m.ConfigDB.DeleteWorkflowSandboxBinding(stopCtx, runID, binding.GroupID); deleteErr != nil {
			joined = errors.Join(joined, deleteErr)
		}
	}
	return joined
}

func (m *WorkflowSandboxManager) create(ctx context.Context, request WorkflowSandboxRequest, groupID string) (*domain.Sandbox, error) {
	definition := request.AgentDefinition
	globalEnv, err := m.ConfigDB.ListGlobalEnv(ctx)
	if err != nil {
		return nil, err
	}
	providerEnv := append([]domain.SandboxEnvVar(nil), globalEnv...)
	if definition != nil {
		// The controller stores the resolved global+agent environment in the
		// frozen definition. Do not merge live globals back into an Agent run.
		providerEnv = append([]domain.SandboxEnvVar(nil), definition.EnvItems...)
	}
	persistedEnv := llms.FilterPersistedRuntimeEnv(providerEnv)
	capsetIDs := workflowAgentCapsets(definition)
	capabilityVars, capabilityTags := capabilities.BuildGatewaySandboxVars(capabilities.ProxyTarget(m.Cap), capsetIDs)
	persistedEnv = domain.MergeEnvItems(persistedEnv, capabilityVars)

	tags := []domain.SandboxTag{
		{Name: "origin", Value: "workflow"},
		{Name: "workflow_run_id", Value: request.RunID},
		{Name: "workflow_node_id", Value: request.NodeID},
		{Name: "workflow_sandbox_group", Value: groupID},
	}
	if definition != nil {
		tags = append(tags,
			domain.SandboxTag{Name: domain.AgentSandboxTagSource, Value: domain.AgentSandboxTagSourceVal},
			domain.SandboxTag{Name: domain.AgentSandboxTagID, Value: definition.ID},
			domain.SandboxTag{Name: domain.AgentSandboxTagName, Value: definition.Name},
		)
	}
	tags = append(tags, capabilityTags...)

	workspaceID := ""
	var workspaceSnapshot *domain.SandboxWorkspace
	if definition != nil {
		workspaceID = strings.TrimSpace(definition.WorkspaceID)
	}
	if workspaceID != "" {
		workspaceConfig, getErr := m.ConfigDB.GetWorkspaceConfig(ctx, workspaceID)
		if getErr != nil {
			return nil, getErr
		}
		workspaceSnapshot = toSandboxWorkspaceSnapshot(workspaceConfig)
	}
	driverValue := ""
	guestImageValue := ""
	if definition != nil {
		driverValue = definition.Driver
		guestImageValue = definition.GuestImage
	}
	driver, err := driverpkg.ResolveSandboxRuntimeDriver(driverValue, m.Config.RuntimeDriver)
	if err != nil {
		return nil, err
	}
	guestImage := driverpkg.ResolveSandboxGuestImage(guestImageValue, driverpkg.DefaultGuestImageForDriver(m.Config, driver))

	var volumeMounts []domain.SandboxVolumeMount
	var volumeWarnings []string
	if definition != nil && len(definition.Volumes) > 0 {
		if m.Volumes == nil {
			return nil, fmt.Errorf("workflow agent volume resolver is required")
		}
		volumeMounts, volumeWarnings, err = m.Volumes.ResolveMounts(ctx, definition.Volumes, volumes.ResolveOptions{})
		if err != nil {
			return nil, err
		}
	}
	title := "Workflow " + request.RunID + " / " + request.NodeID
	if definition != nil && strings.TrimSpace(definition.Name) != "" {
		title = definition.Name + " / " + request.NodeID
	}
	sandbox, err := m.Store.CreateSandboxWithOptions(ctx, title, "", driver, guestImage, workspaceID, domain.SandboxTypeManual,
		workspaceSnapshot, persistedEnv, tags, sessionstore.CreateSandboxOptions{VolumeMounts: volumeMounts})
	if err != nil {
		return nil, err
	}
	sandbox.ProviderEnvItems = providerEnv
	for _, warning := range volumeWarnings {
		m.publishEvent(ctx, sandbox.Summary.ID, domain.SandboxEvent{
			ID: uuid.NewString(), Type: "sandbox.volume.warning", Level: "warn", Message: warning, CreatedAt: time.Now().UTC(),
		})
	}
	if err := workspaces.PrepareSessionWorkspace(ctx, m.Config, m.ConfigDB, sandbox); err != nil {
		m.markSandboxFailed(ctx, sandbox)
		return nil, err
	}
	writeCapabilityGuide(ctx, m.Cap, m.Store, m.Streams, sandbox, capsetIDs)
	if err := m.Driver.StartSandboxVM(ctx, sandbox); err != nil {
		m.markSandboxFailed(ctx, sandbox)
		return nil, err
	}
	sandbox.Summary.VMStatus = domain.VMStatusRunning
	if err := m.Store.UpdateSandbox(ctx, sandbox); err != nil {
		m.stopUnboundSandbox(ctx, sandbox)
		return nil, err
	}
	m.publishSandboxUpdated(&sandbox.Summary)
	m.publishEvent(ctx, sandbox.Summary.ID, domain.SandboxEvent{
		ID: uuid.NewString(), Type: "sandbox.created", Level: "info",
		Message:   fmt.Sprintf("workflow sandbox started with %s driver using guest image %s", sandbox.Summary.Driver, sandbox.Summary.GuestImage),
		CreatedAt: time.Now().UTC(),
	})
	loaded, err := m.Store.GetSandbox(ctx, sandbox.Summary.ID)
	if err != nil {
		m.stopUnboundSandbox(ctx, sandbox)
		return nil, err
	}
	domain.RestoreSandboxTransientFields(loaded, sandbox)
	if m.CapTokens != nil {
		m.CapTokens.IndexSandbox(loaded)
	}
	return loaded, nil
}

func (m *WorkflowSandboxManager) ensureRunning(ctx context.Context, sandbox *domain.Sandbox, definition *domain.AgentDefinition) (*domain.Sandbox, error) {
	globalEnv, err := m.ConfigDB.ListGlobalEnv(ctx)
	if err != nil {
		return nil, err
	}
	providerEnv := domain.MergeEnvItems(globalEnv, sandbox.EnvItems)
	if definition != nil {
		providerEnv = append([]domain.SandboxEnvVar(nil), definition.EnvItems...)
	}
	sandbox.ProviderEnvItems = providerEnv
	if sandbox.Summary.VMStatus != domain.VMStatusRunning {
		if err := workspaces.PrepareSessionWorkspace(ctx, m.Config, m.ConfigDB, sandbox); err != nil {
			return nil, err
		}
		writeCapabilityGuide(ctx, m.Cap, m.Store, m.Streams, sandbox, capabilities.SandboxCapsets(sandbox))
		if err := m.Driver.StartSandboxVM(ctx, sandbox); err != nil {
			return nil, err
		}
		sandbox.Summary.VMStatus = domain.VMStatusRunning
		if err := m.Store.UpdateSandbox(ctx, sandbox); err != nil {
			return nil, err
		}
		m.publishSandboxUpdated(&sandbox.Summary)
		m.publishEvent(ctx, sandbox.Summary.ID, domain.SandboxEvent{
			ID: uuid.NewString(), Type: "sandbox.resumed", Level: "info", Message: "workflow sandbox resumed", CreatedAt: time.Now().UTC(),
		})
	}
	loaded, err := m.Store.GetSandbox(ctx, sandbox.Summary.ID)
	if err != nil {
		return nil, err
	}
	domain.RestoreSandboxTransientFields(loaded, sandbox)
	if m.CapTokens != nil {
		m.CapTokens.IndexSandbox(loaded)
	}
	return loaded, nil
}

func (m *WorkflowSandboxManager) validate() error {
	if m == nil || m.Config == nil || m.Store == nil || m.ConfigDB == nil || m.Driver == nil {
		return fmt.Errorf("workflow sandbox manager is not configured")
	}
	return nil
}

func (m *WorkflowSandboxManager) markSandboxFailed(ctx context.Context, sandbox *domain.Sandbox) {
	if sandbox == nil {
		return
	}
	sandbox.Summary.VMStatus = domain.VMStatusFailed
	_ = m.Store.UpdateSandbox(context.WithoutCancel(ctx), sandbox)
}

func (m *WorkflowSandboxManager) stopUnboundSandbox(ctx context.Context, sandbox *domain.Sandbox) {
	if sandbox == nil || sandbox.Summary.VMStatus != domain.VMStatusRunning {
		return
	}
	stopCtx := context.WithoutCancel(ctx)
	if err := m.Driver.StopSandboxVM(stopCtx, sandbox); err != nil {
		return
	}
	sandbox.Summary.VMStatus = domain.VMStatusStopped
	_ = m.Store.UpdateSandbox(stopCtx, sandbox)
	if m.CapTokens != nil {
		m.CapTokens.RevokeSandbox(sandbox.Summary.ID)
	}
}

func (m *WorkflowSandboxManager) publishSandboxUpdated(summary *domain.SandboxSummary) {
	if m.Streams != nil {
		m.Streams.PublishSandboxUpdated(summary)
	}
}

func (m *WorkflowSandboxManager) publishEvent(ctx context.Context, sandboxID string, event domain.SandboxEvent) {
	if err := m.Store.AddEvent(context.WithoutCancel(ctx), sandboxID, event); err == nil && m.Streams != nil {
		m.Streams.PublishEventAdded(sandboxID, event)
	}
}

func (m *WorkflowSandboxManager) lockGroup(key string) func() {
	m.locksMu.Lock()
	lock := m.locks[key]
	if lock == nil {
		lock = &workflowSandboxGroupLock{}
		m.locks[key] = lock
	}
	lock.refs++
	m.locksMu.Unlock()
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		m.locksMu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(m.locks, key)
		}
		m.locksMu.Unlock()
	}
}

func workflowSandboxBindingGroup(nodeID, explicitGroup string) string {
	explicitGroup = strings.TrimSpace(explicitGroup)
	if explicitGroup != "" {
		return "group:" + explicitGroup
	}
	return "node:" + strings.TrimSpace(nodeID)
}

func workflowAgentCapsets(definition *domain.AgentDefinition) []string {
	if definition == nil {
		return nil
	}
	return append([]string(nil), definition.CapsetIDs...)
}
