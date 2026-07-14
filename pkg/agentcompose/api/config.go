package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	appconfig "agent-compose/pkg/config"
	"agent-compose/pkg/llms"
	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workspaces"
	agentcomposev1 "agent-compose/proto/agentcompose/v1"
)

type ConfigStore interface {
	ListGlobalEnv(ctx context.Context) ([]domain.SandboxEnvVar, error)
	ReplaceGlobalEnv(ctx context.Context, items []domain.SandboxEnvVar) ([]domain.SandboxEnvVar, error)
	ListWorkspaceConfigs(ctx context.Context) ([]domain.WorkspaceConfig, error)
	GetWorkspaceConfig(ctx context.Context, id string) (domain.WorkspaceConfig, error)
	CreateWorkspaceConfig(ctx context.Context, item domain.WorkspaceConfig) (domain.WorkspaceConfig, error)
	UpdateWorkspaceConfig(ctx context.Context, item domain.WorkspaceConfig) (domain.WorkspaceConfig, error)
	DeleteWorkspaceConfig(ctx context.Context, id string) error
	GetCapabilityGateway(ctx context.Context) (domain.CapabilityGatewaySettings, error)
	SaveCapabilityGateway(ctx context.Context, settings domain.CapabilityGatewaySettings) (domain.CapabilityGatewaySettings, error)
	ListLLMProviderConfigs(ctx context.Context) ([]llms.ProviderConfig, error)
	GetLLMProviderConfig(ctx context.Context, id string) (llms.ProviderConfig, error)
	GetLLMProviderAPIKey(ctx context.Context, id string) (string, error)
	SaveSystemLLMProviderConfig(ctx context.Context, item llms.ProviderConfig, preserveAPIKey bool) (llms.ProviderConfig, error)
	DeleteSystemLLMProviderConfig(ctx context.Context, id string) error
	CountActiveLLMFacadeTokensForProvider(ctx context.Context, id string) (int, error)
}

type ConfigHandler struct {
	config *appconfig.Config
	store  ConfigStore
}

func NewConfigHandler(config *appconfig.Config, store ConfigStore) *ConfigHandler {
	return &ConfigHandler{config: config, store: store}
}

func (h *ConfigHandler) GetRuntimeConfig(ctx context.Context, req *connect.Request[emptypb.Empty]) (*connect.Response[agentcomposev1.RuntimeConfigResponse], error) {
	_ = ctx
	_ = req
	return connect.NewResponse(&agentcomposev1.RuntimeConfigResponse{
		AgentComposeHost: strings.TrimRight(strings.TrimSpace(h.config.AgentComposeHost), "/"),
	}), nil
}

func (h *ConfigHandler) GetGlobalEnvConfig(ctx context.Context, req *connect.Request[emptypb.Empty]) (*connect.Response[agentcomposev1.GlobalEnvConfigResponse], error) {
	_ = req
	items, err := h.store.ListGlobalEnv(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(GlobalEnvConfigToProto(items)), nil
}

func (h *ConfigHandler) UpdateGlobalEnvConfig(ctx context.Context, req *connect.Request[agentcomposev1.UpdateGlobalEnvConfigRequest]) (*connect.Response[agentcomposev1.GlobalEnvConfigResponse], error) {
	items := domain.NormalizeEnvItems(EnvItemsFromProto(req.Msg.GetEnvItems()))
	items, err := h.preserveUnchangedGlobalEnvSecrets(ctx, items)
	if err != nil {
		return nil, err
	}
	saved, err := h.store.ReplaceGlobalEnv(ctx, items)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(GlobalEnvConfigToProto(saved)), nil
}

func (h *ConfigHandler) ListLLMProviderConfigs(ctx context.Context, req *connect.Request[agentcomposev1.ListLLMProviderConfigsRequest]) (*connect.Response[agentcomposev1.ListLLMProviderConfigsResponse], error) {
	items, err := h.store.ListLLMProviderConfigs(ctx)
	if err != nil {
		return nil, ConnectErrorForDomain(err)
	}
	response := &agentcomposev1.ListLLMProviderConfigsResponse{}
	for _, item := range items {
		if !req.Msg.GetIncludeAuto() && strings.TrimSpace(item.Provider.Scope) == llms.ProviderScopeEnvDefault {
			continue
		}
		response.Providers = append(response.Providers, LLMProviderConfigToProto(item))
	}
	return connect.NewResponse(response), nil
}

func (h *ConfigHandler) SaveLLMProviderConfig(ctx context.Context, req *connect.Request[agentcomposev1.SaveLLMProviderConfigRequest]) (*connect.Response[agentcomposev1.LLMProviderConfigResponse], error) {
	if req.Msg.GetProvider() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("llm provider config is required"))
	}
	if req.Msg.GetClearApiKey() && strings.TrimSpace(req.Msg.GetApiKey()) != "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("api_key and clear_api_key cannot both be set"))
	}
	item, err := LLMProviderConfigFromProto(req.Msg.GetProvider())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if err := validateSystemLLMProviderConfig(item); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	item.Provider.APIKey = strings.TrimSpace(req.Msg.GetApiKey())
	preserveAPIKey := !req.Msg.GetClearApiKey() && item.Provider.APIKey == ""
	saved, err := h.store.SaveSystemLLMProviderConfig(ctx, item, preserveAPIKey)
	if err != nil {
		return nil, ConnectErrorForDomain(err)
	}
	return connect.NewResponse(&agentcomposev1.LLMProviderConfigResponse{Provider: LLMProviderConfigToProto(saved)}), nil
}

func (h *ConfigHandler) DeleteLLMProviderConfig(ctx context.Context, req *connect.Request[agentcomposev1.DeleteLLMProviderConfigRequest]) (*connect.Response[emptypb.Empty], error) {
	providerID := strings.TrimSpace(req.Msg.GetProviderId())
	if providerID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("llm provider id is required"))
	}
	item, err := h.store.GetLLMProviderConfig(ctx, providerID)
	if err != nil {
		return nil, ConnectErrorForDomain(err)
	}
	if strings.TrimSpace(item.Provider.Scope) != llms.ProviderScopeSystem {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("only system llm providers can be deleted"))
	}
	activeTokens, err := h.store.CountActiveLLMFacadeTokensForProvider(ctx, providerID)
	if err != nil {
		return nil, ConnectErrorForDomain(err)
	}
	if activeTokens > 0 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("llm provider %q is in use by %d active runtime token(s)", providerID, activeTokens))
	}
	if err := h.store.DeleteSystemLLMProviderConfig(ctx, providerID); err != nil {
		return nil, ConnectErrorForDomain(err)
	}
	return connect.NewResponse(&emptypb.Empty{}), nil
}

func (h *ConfigHandler) TestLLMProviderConfig(ctx context.Context, req *connect.Request[agentcomposev1.TestLLMProviderConfigRequest]) (*connect.Response[agentcomposev1.TestLLMProviderConfigResponse], error) {
	if req.Msg.GetProvider() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("llm provider config is required"))
	}
	draft, err := LLMProviderConfigFromProto(req.Msg.GetProvider())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	item := draft
	providerID := strings.TrimSpace(draft.Provider.ID)
	if providerID != "" {
		existing, getErr := h.store.GetLLMProviderConfig(ctx, providerID)
		switch {
		case getErr == nil:
			item = existing
			if existing.APIKeySet {
				apiKey, keyErr := h.store.GetLLMProviderAPIKey(ctx, providerID)
				if keyErr != nil {
					return nil, ConnectErrorForDomain(keyErr)
				}
				item.Provider.APIKey = apiKey
			}
			if llmProviderDraftHasOverrides(req.Msg.GetProvider()) {
				item = overlayLLMProviderConfig(item, draft, req.Msg.GetProvider())
			}
		case errors.Is(getErr, domain.ErrNotFound):
			// A client-generated id is valid for an unsaved draft.
		default:
			return nil, ConnectErrorForDomain(getErr)
		}
	}
	if apiKey := strings.TrimSpace(req.Msg.GetApiKey()); apiKey != "" {
		item.Provider.APIKey = apiKey
	}
	startedAt := time.Now()
	model, testErr := h.testLLMProvider(ctx, item, req.Msg.GetModelId())
	latency := time.Since(startedAt).Milliseconds()
	response := &agentcomposev1.TestLLMProviderConfigResponse{
		Ok:        testErr == nil,
		LatencyMs: latency,
		Model:     model,
	}
	if testErr != nil {
		response.Error = redactLLMProviderTestError(testErr, item.Provider.APIKey)
	}
	return connect.NewResponse(response), nil
}

func LLMProviderConfigToProto(item llms.ProviderConfig) *agentcomposev1.LLMProviderConfig {
	provider := item.Provider
	result := &agentcomposev1.LLMProviderConfig{
		ProviderId:                   provider.ID,
		Name:                         provider.Name,
		ProviderType:                 llms.NormalizeProviderType(provider.ProviderType),
		DefaultWireApi:               llms.NormalizeWireAPI(provider.DefaultWireAPI),
		BaseUrl:                      provider.BaseURL,
		ApiKeySet:                    item.APIKeySet,
		AuthHeader:                   provider.AuthHeader,
		AuthScheme:                   provider.AuthScheme,
		HeadersJson:                  provider.HeadersJSON,
		UseGenericResponsesTextParts: provider.UseGenericResponsesTextParts,
		Weight:                       int32(provider.Weight),
		Enabled:                      provider.Enabled,
		Scope:                        provider.Scope,
		Editable:                     strings.TrimSpace(provider.Scope) == llms.ProviderScopeSystem,
		CreatedAt:                    formatLLMConfigTime(provider.CreatedAt),
		UpdatedAt:                    formatLLMConfigTime(provider.UpdatedAt),
		ActiveFacadeTokenCount:       int32(item.ActiveFacadeTokenCount),
	}
	for _, model := range item.Models {
		result.Models = append(result.Models, &agentcomposev1.LLMProviderModelConfig{
			ModelId:      model.Model.ID,
			Name:         model.Model.Name,
			Description:  model.Model.Description,
			DefaultModel: model.Model.DefaultModel,
			Enabled:      model.Model.Enabled,
			WireApi:      normalizeOptionalLLMWireAPI(model.WireAPI),
			Weight:       int32(model.Weight),
			Scope:        model.Model.Scope,
		})
	}
	return result
}

func LLMProviderConfigFromProto(item *agentcomposev1.LLMProviderConfig) (llms.ProviderConfig, error) {
	if item == nil {
		return llms.ProviderConfig{}, fmt.Errorf("llm provider config is required")
	}
	scope := strings.TrimSpace(item.GetScope())
	if scope == "" {
		scope = llms.ProviderScopeSystem
	}
	result := llms.ProviderConfig{Provider: llms.Provider{
		ID:                           strings.TrimSpace(item.GetProviderId()),
		Name:                         strings.TrimSpace(item.GetName()),
		ProviderType:                 llms.NormalizeProviderType(item.GetProviderType()),
		DefaultWireAPI:               llms.NormalizeWireAPI(item.GetDefaultWireApi()),
		BaseURL:                      strings.TrimSpace(item.GetBaseUrl()),
		AuthHeader:                   strings.TrimSpace(item.GetAuthHeader()),
		AuthScheme:                   strings.TrimSpace(item.GetAuthScheme()),
		HeadersJSON:                  strings.TrimSpace(item.GetHeadersJson()),
		UseGenericResponsesTextParts: item.GetUseGenericResponsesTextParts(),
		Weight:                       int(item.GetWeight()),
		Enabled:                      item.GetEnabled(),
		Scope:                        scope,
	}}
	for _, model := range item.GetModels() {
		if model == nil {
			continue
		}
		modelScope := strings.TrimSpace(model.GetScope())
		if modelScope == "" {
			modelScope = llms.ProviderScopeSystem
		}
		result.Models = append(result.Models, llms.ProviderModelConfig{
			Model: llms.Model{
				ID:           strings.TrimSpace(model.GetModelId()),
				Name:         strings.TrimSpace(model.GetName()),
				Description:  strings.TrimSpace(model.GetDescription()),
				DefaultModel: model.GetDefaultModel(),
				Enabled:      model.GetEnabled(),
				Scope:        modelScope,
			},
			WireAPI: normalizeOptionalLLMWireAPI(model.GetWireApi()),
			Weight:  int(model.GetWeight()),
		})
	}
	return result, nil
}

func validateSystemLLMProviderConfig(item llms.ProviderConfig) error {
	if strings.TrimSpace(item.Provider.Scope) != llms.ProviderScopeSystem {
		return fmt.Errorf("only system llm providers can be saved")
	}
	for _, model := range item.Models {
		if strings.TrimSpace(model.Model.Scope) != llms.ProviderScopeSystem {
			return fmt.Errorf("only system llm models can be saved")
		}
	}
	return nil
}

func normalizeOptionalLLMWireAPI(value string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	return llms.NormalizeWireAPI(value)
}

func overlayLLMProviderConfig(existing, draft llms.ProviderConfig, raw *agentcomposev1.LLMProviderConfig) llms.ProviderConfig {
	result := existing
	if value := strings.TrimSpace(draft.Provider.ID); value != "" {
		result.Provider.ID = value
	}
	if value := strings.TrimSpace(draft.Provider.Name); value != "" {
		result.Provider.Name = value
	}
	if value := strings.TrimSpace(draft.Provider.ProviderType); value != "" {
		result.Provider.ProviderType = value
	}
	if value := strings.TrimSpace(draft.Provider.DefaultWireAPI); value != "" {
		result.Provider.DefaultWireAPI = value
	}
	if value := strings.TrimSpace(draft.Provider.BaseURL); value != "" {
		result.Provider.BaseURL = value
	}
	if value := strings.TrimSpace(draft.Provider.AuthHeader); value != "" {
		result.Provider.AuthHeader = value
	}
	// AuthScheme is intentionally allowed to be empty (for example x-api-key
	// authentication). A complete UI draft always carries provider_type and
	// auth_header, which lets an empty scheme act as an explicit override while
	// a minimal {provider_id} probe continues to reuse the stored value.
	if raw != nil && (strings.TrimSpace(raw.GetAuthScheme()) != "" || strings.TrimSpace(raw.GetAuthHeader()) != "" || strings.TrimSpace(raw.GetProviderType()) != "") {
		result.Provider.AuthScheme = strings.TrimSpace(draft.Provider.AuthScheme)
	}
	if value := strings.TrimSpace(draft.Provider.HeadersJSON); value != "" {
		result.Provider.HeadersJSON = value
	}
	if value := strings.TrimSpace(draft.Provider.Scope); value != "" {
		result.Provider.Scope = value
	}
	if raw != nil && (raw.GetWeight() != 0 || strings.TrimSpace(raw.GetName()) != "") {
		result.Provider.Weight = draft.Provider.Weight
	}
	result.Provider.UseGenericResponsesTextParts = draft.Provider.UseGenericResponsesTextParts
	result.Provider.Enabled = draft.Provider.Enabled
	if len(draft.Models) > 0 {
		result.Models = draft.Models
	}
	return result
}

func llmProviderDraftHasOverrides(item *agentcomposev1.LLMProviderConfig) bool {
	if item == nil {
		return false
	}
	return strings.TrimSpace(item.GetName()) != "" ||
		strings.TrimSpace(item.GetProviderType()) != "" ||
		strings.TrimSpace(item.GetDefaultWireApi()) != "" ||
		strings.TrimSpace(item.GetBaseUrl()) != "" ||
		strings.TrimSpace(item.GetAuthHeader()) != "" ||
		strings.TrimSpace(item.GetAuthScheme()) != "" ||
		strings.TrimSpace(item.GetHeadersJson()) != "" ||
		item.GetWeight() != 0 ||
		len(item.GetModels()) > 0
}

func (h *ConfigHandler) testLLMProvider(ctx context.Context, item llms.ProviderConfig, requestedModel string) (string, error) {
	provider := item.Provider
	providerType := llms.NormalizeProviderType(provider.ProviderType)
	if providerType != llms.ProviderFamilyOpenAI && providerType != llms.ProviderFamilyAnthropic {
		return "", fmt.Errorf("unsupported llm provider type %q", provider.ProviderType)
	}
	modelConfig, ok := selectLLMProviderTestModel(item.Models, requestedModel)
	if !ok {
		return "", fmt.Errorf("llm model is required")
	}
	model := strings.TrimSpace(modelConfig.Model.Name)
	if model == "" {
		model = strings.TrimSpace(modelConfig.Model.ID)
	}
	wireAPI := llms.NormalizeWireAPI(modelConfig.WireAPI)
	if strings.TrimSpace(modelConfig.WireAPI) == "" {
		wireAPI = llms.NormalizeWireAPI(provider.DefaultWireAPI)
	}
	switch providerType {
	case llms.ProviderFamilyOpenAI:
		if wireAPI != llms.APIProtocolResponses && wireAPI != llms.APIProtocolChatCompletions {
			return model, fmt.Errorf("openai-compatible provider does not support wire api %q", wireAPI)
		}
	case llms.ProviderFamilyAnthropic:
		if wireAPI != llms.APIProtocolMessages {
			return model, fmt.Errorf("anthropic-compatible provider requires wire api %q", llms.APIProtocolMessages)
		}
	}
	endpoint := llms.EndpointForProvider(provider, wireAPI)
	if strings.TrimSpace(endpoint) == "" {
		return model, fmt.Errorf("llm provider base url is required")
	}
	headers, err := llms.ProviderForwardHeaders(provider)
	if err != nil {
		return model, err
	}
	timeout := 10 * time.Second
	if h.config != nil && h.config.LLMTimeout > 0 && h.config.LLMTimeout < timeout {
		timeout = h.config.LLMTimeout
	}
	testCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client := &http.Client{Timeout: timeout}
	if providerType == llms.ProviderFamilyAnthropic {
		return testAnthropicMessagesProvider(testCtx, client, endpoint, headers, model)
	}
	result, err := llms.Generate(testCtx, client, llms.GenerateRequest{
		Endpoint: endpoint,
		Protocol: wireAPI,
		Prompt:   "Reply with OK.",
		Model:    model,
		Headers:  headers,
	})
	if err != nil {
		return model, err
	}
	if strings.TrimSpace(result.Model) != "" {
		model = strings.TrimSpace(result.Model)
	}
	return model, nil
}

func selectLLMProviderTestModel(models []llms.ProviderModelConfig, requested string) (llms.ProviderModelConfig, bool) {
	requested = strings.TrimSpace(requested)
	if requested != "" {
		for _, model := range models {
			if model.Model.ID == requested || model.Model.Name == requested {
				return model, true
			}
		}
		return llms.ProviderModelConfig{}, false
	}
	for _, model := range models {
		if model.Model.Enabled && model.Model.DefaultModel {
			return model, true
		}
	}
	for _, model := range models {
		if model.Model.Enabled {
			return model, true
		}
	}
	if len(models) > 0 {
		return models[0], true
	}
	return llms.ProviderModelConfig{}, false
}

func testAnthropicMessagesProvider(ctx context.Context, client *http.Client, endpoint string, headers http.Header, model string) (string, error) {
	body, err := json.Marshal(map[string]any{
		"model":      model,
		"max_tokens": 1,
		"messages": []map[string]string{{
			"role":    "user",
			"content": "Reply with OK.",
		}},
	})
	if err != nil {
		return model, fmt.Errorf("encode anthropic provider test request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return model, fmt.Errorf("create anthropic provider test request: %w", err)
	}
	llms.ApplyForwardHeaders(httpReq.Header, headers)
	if strings.TrimSpace(httpReq.Header.Get("anthropic-version")) == "" {
		httpReq.Header.Set("anthropic-version", "2023-06-01")
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return model, fmt.Errorf("call anthropic provider: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return model, fmt.Errorf("read anthropic provider response: %w", err)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		message := ""
		var failure struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(responseBody, &failure) == nil {
			message = strings.TrimSpace(failure.Error.Message)
		}
		if message == "" {
			return model, fmt.Errorf("anthropic provider returned %s", resp.Status)
		}
		return model, fmt.Errorf("anthropic provider returned %s: %s", resp.Status, message)
	}
	var success struct {
		Model string `json:"model"`
	}
	if json.Unmarshal(responseBody, &success) == nil && strings.TrimSpace(success.Model) != "" {
		model = strings.TrimSpace(success.Model)
	}
	return model, nil
}

func redactLLMProviderTestError(err error, apiKey string) string {
	if err == nil {
		return ""
	}
	message := strings.TrimSpace(err.Error())
	apiKey = strings.TrimSpace(apiKey)
	if apiKey != "" {
		message = strings.ReplaceAll(message, apiKey, "[redacted]")
		message = strings.ReplaceAll(message, url.QueryEscape(apiKey), "[redacted]")
	}
	const maxErrorLength = 2048
	if len(message) > maxErrorLength {
		message = message[:maxErrorLength] + "..."
	}
	return message
}

func formatLLMConfigTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

func (h *ConfigHandler) GetCapabilityGatewayConfig(ctx context.Context, req *connect.Request[emptypb.Empty]) (*connect.Response[agentcomposev1.CapabilityGatewayConfig], error) {
	_ = req
	settings, err := h.store.GetCapabilityGateway(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(CapabilityGatewayConfigToProto(settings)), nil
}

func (h *ConfigHandler) UpdateCapabilityGatewayConfig(ctx context.Context, req *connect.Request[agentcomposev1.UpdateCapabilityGatewayConfigRequest]) (*connect.Response[agentcomposev1.CapabilityGatewayConfig], error) {
	token := strings.TrimSpace(req.Msg.GetToken())
	saved, err := h.store.SaveCapabilityGateway(ctx, domain.CapabilityGatewaySettings{
		Addr:  req.Msg.GetAddr(),
		Token: token,
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(CapabilityGatewayConfigToProto(saved)), nil
}

func (h *ConfigHandler) preserveUnchangedGlobalEnvSecrets(ctx context.Context, items []domain.SandboxEnvVar) ([]domain.SandboxEnvVar, error) {
	existingItems, err := h.store.ListGlobalEnv(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	existingByName := make(map[string]domain.SandboxEnvVar, len(existingItems))
	for _, item := range existingItems {
		name := strings.TrimSpace(item.Name)
		if name != "" {
			existingByName[name] = item
		}
	}
	for index, item := range items {
		name := strings.TrimSpace(item.Name)
		if name == "" || !item.Secret || strings.TrimSpace(item.Value) != "" {
			continue
		}
		existing, ok := existingByName[name]
		if !ok || !existing.Secret || existing.Value == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("secret env %s requires a value", name))
		}
		items[index].Value = existing.Value
	}
	return items, nil
}

func (h *ConfigHandler) ListWorkspaceConfigs(ctx context.Context, req *connect.Request[emptypb.Empty]) (*connect.Response[agentcomposev1.ListWorkspaceConfigsResponse], error) {
	_ = req
	items, err := h.store.ListWorkspaceConfigs(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	resp := &agentcomposev1.ListWorkspaceConfigsResponse{}
	for _, item := range items {
		resp.Workspaces = append(resp.Workspaces, WorkspaceConfigToProto(item))
	}
	return connect.NewResponse(resp), nil
}

func (h *ConfigHandler) CreateWorkspaceConfig(ctx context.Context, req *connect.Request[agentcomposev1.CreateWorkspaceConfigRequest]) (*connect.Response[agentcomposev1.WorkspaceConfigResponse], error) {
	configJSON := strings.TrimSpace(req.Msg.GetConfigJson())
	workspaceType := strings.ToLower(strings.TrimSpace(req.Msg.GetType()))
	workspaceID := ""
	if workspaceType == "file" {
		workspaceID = uuid.NewString()
		configJSON = workspaces.DefaultFileConfigJSON(h.config, workspaceID)
		if _, err := workspaces.ValidateFileWorkspaceConfig(h.config, workspaceID, configJSON); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		if err := h.checkFileWorkspaceContentCreatable(workspaceID); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	item, err := h.store.CreateWorkspaceConfig(ctx, domain.WorkspaceConfig{
		ID:         workspaceID,
		Name:       req.Msg.GetName(),
		Type:       workspaceType,
		ConfigJSON: configJSON,
		Comment:    req.Msg.GetComment(),
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if workspaceType == "file" {
		if err := h.createFileWorkspaceContent(item.ID, item.ConfigJSON); err != nil {
			deleteErr := h.store.DeleteWorkspaceConfig(ctx, item.ID)
			if deleteErr != nil {
				return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("create file workspace content: %w; rollback workspace config: %v", err, deleteErr))
			}
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(&agentcomposev1.WorkspaceConfigResponse{Workspace: WorkspaceConfigToProto(item)}), nil
}

func (h *ConfigHandler) UpdateWorkspaceConfig(ctx context.Context, req *connect.Request[agentcomposev1.UpdateWorkspaceConfigRequest]) (*connect.Response[agentcomposev1.WorkspaceConfigResponse], error) {
	configJSON := strings.TrimSpace(req.Msg.GetConfigJson())
	workspaceType := strings.ToLower(strings.TrimSpace(req.Msg.GetType()))
	previous, err := h.store.GetWorkspaceConfig(ctx, req.Msg.GetWorkspaceId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if workspaceType == "file" {
		configJSON = workspaces.DefaultFileConfigJSON(h.config, req.Msg.GetWorkspaceId())
		if _, err := workspaces.ValidateFileWorkspaceConfig(h.config, req.Msg.GetWorkspaceId(), configJSON); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	wasFile := strings.EqualFold(strings.TrimSpace(previous.Type), "file")
	if workspaceType == "file" {
		if err := h.checkFileWorkspaceContentCreatable(req.Msg.GetWorkspaceId()); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	} else if wasFile {
		if err := h.checkFileWorkspaceContentRemovable(previous); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	item, err := h.store.UpdateWorkspaceConfig(ctx, domain.WorkspaceConfig{
		ID:         req.Msg.GetWorkspaceId(),
		Name:       req.Msg.GetName(),
		Type:       workspaceType,
		ConfigJSON: configJSON,
		Comment:    req.Msg.GetComment(),
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if workspaceType == "file" {
		if err := h.createFileWorkspaceContent(item.ID, item.ConfigJSON); err != nil {
			_, rollbackErr := h.store.UpdateWorkspaceConfig(ctx, previous)
			if rollbackErr != nil {
				return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("create file workspace content: %w; rollback workspace config: %v", err, rollbackErr))
			}
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	} else if wasFile {
		if err := h.removeFileWorkspaceContent(previous); err != nil {
			_, rollbackErr := h.store.UpdateWorkspaceConfig(ctx, previous)
			if rollbackErr != nil {
				return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("remove file workspace content: %w; rollback workspace config: %v", err, rollbackErr))
			}
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(&agentcomposev1.WorkspaceConfigResponse{Workspace: WorkspaceConfigToProto(item)}), nil
}

func (h *ConfigHandler) DeleteWorkspaceConfig(ctx context.Context, req *connect.Request[agentcomposev1.WorkspaceConfigIDRequest]) (*connect.Response[emptypb.Empty], error) {
	workspace, err := h.store.GetWorkspaceConfig(ctx, req.Msg.GetWorkspaceId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if strings.EqualFold(strings.TrimSpace(workspace.Type), "file") {
		if err := h.checkFileWorkspaceContentRemovable(workspace); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	if err := h.store.DeleteWorkspaceConfig(ctx, req.Msg.GetWorkspaceId()); err != nil {
		if errors.Is(err, domain.ErrReferenced) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		}
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if strings.EqualFold(strings.TrimSpace(workspace.Type), "file") {
		if err := h.removeFileWorkspaceContent(workspace); err != nil {
			_, rollbackErr := h.store.CreateWorkspaceConfig(ctx, workspace)
			if rollbackErr != nil {
				return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("remove file workspace content: %w; rollback workspace config: %v", err, rollbackErr))
			}
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(&emptypb.Empty{}), nil
}

func (h *ConfigHandler) createFileWorkspaceContent(workspaceID, configJSON string) error {
	content, err := workspaces.OpenFileWorkspaceContent(h.config, domain.WorkspaceConfig{
		ID:         workspaceID,
		Type:       "file",
		ConfigJSON: configJSON,
	})
	if err != nil {
		return err
	}
	return content.Root.Close()
}

func (h *ConfigHandler) checkFileWorkspaceContentCreatable(workspaceID string) error {
	relRoot, err := workspaces.FileWorkspaceContentRelRoot(workspaceID)
	if err != nil {
		return err
	}
	dataRoot, err := workspaces.OpenFileWorkspaceDataRoot(h.config)
	if err != nil {
		return err
	}
	defer func() { _ = dataRoot.Close() }()
	for _, dir := range []string{"workspaces", filepath.ToSlash(filepath.Join("workspaces", strings.TrimSpace(workspaceID))), relRoot} {
		info, err := dataRoot.Lstat(dir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("file workspace path %s is a symlink", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("file workspace path %s is not a directory", dir)
		}
	}
	return nil
}

func (h *ConfigHandler) checkFileWorkspaceContentRemovable(workspace domain.WorkspaceConfig) error {
	dataRoot, _, err := h.fileWorkspaceContentRemovalTarget(workspace)
	if err != nil {
		return err
	}
	return dataRoot.Close()
}

func (h *ConfigHandler) removeFileWorkspaceContent(workspace domain.WorkspaceConfig) error {
	dataRoot, relRoot, err := h.fileWorkspaceContentRemovalTarget(workspace)
	if err != nil {
		return err
	}
	defer func() { _ = dataRoot.Close() }()
	return dataRoot.RemoveAll(relRoot)
}

func (h *ConfigHandler) fileWorkspaceContentRemovalTarget(workspace domain.WorkspaceConfig) (*os.Root, string, error) {
	dataRoot, err := workspaces.OpenFileWorkspaceDataRoot(h.config)
	if err != nil {
		return nil, "", err
	}
	relRoot, err := workspaces.FileWorkspaceContentRelRoot(workspace.ID)
	if err != nil {
		_ = dataRoot.Close()
		return nil, "", err
	}
	info, err := dataRoot.Lstat(relRoot)
	if err != nil && !os.IsNotExist(err) {
		_ = dataRoot.Close()
		return nil, "", err
	}
	if err == nil && info.Mode()&os.ModeSymlink != 0 {
		_ = dataRoot.Close()
		return nil, "", fmt.Errorf("file workspace content root %s is a symlink", relRoot)
	}
	return dataRoot, relRoot, nil
}
