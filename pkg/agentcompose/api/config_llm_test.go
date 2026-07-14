package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	appconfig "agent-compose/pkg/config"
	"agent-compose/pkg/llms"
	domain "agent-compose/pkg/model"
	agentcomposev1 "agent-compose/proto/agentcompose/v1"
	"agent-compose/proto/agentcompose/v1/agentcomposev1connect"
)

func TestConfigServiceConnectJSONListsRedactedProviderConfigs(t *testing.T) {
	store := newLLMConfigHandlerStore()
	store.items["system"] = testLLMProviderConfig("system", llms.ProviderScopeSystem, "must-not-leak")
	_, service := agentcomposev1connect.NewConfigServiceHandler(NewConfigHandler(&appconfig.Config{}, store))
	server := httptest.NewServer(service)
	defer server.Close()

	request, err := http.NewRequest(http.MethodPost, server.URL+agentcomposev1connect.ConfigServiceListLLMProviderConfigsProcedure, strings.NewReader(`{"includeAuto":true}`))
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Connect-Protocol-Version", "1")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("Connect JSON request error = %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("Connect JSON status = %s", response.Status)
	}
	var payload struct {
		Providers []struct {
			ProviderID string `json:"providerId"`
			APIKeySet  bool   `json:"apiKeySet"`
			APIKey     string `json:"apiKey"`
		} `json:"providers"`
	}
	if err := json.NewDecoder(response.Body).Decode(&payload); err != nil {
		t.Fatalf("decode Connect JSON response: %v", err)
	}
	if len(payload.Providers) != 1 || payload.Providers[0].ProviderID != "system" || !payload.Providers[0].APIKeySet {
		t.Fatalf("Connect JSON providers = %#v", payload.Providers)
	}
	if payload.Providers[0].APIKey != "" {
		t.Fatalf("Connect JSON leaked apiKey = %q", payload.Providers[0].APIKey)
	}
}

func TestConfigHandlerListLLMProviderConfigsFiltersAutoAndNeverReturnsAPIKey(t *testing.T) {
	store := newLLMConfigHandlerStore()
	store.items["system"] = testLLMProviderConfig("system", llms.ProviderScopeSystem, "system-secret")
	store.items["auto"] = testLLMProviderConfig("auto", llms.ProviderScopeEnvDefault, "auto-secret")
	handler := NewConfigHandler(&appconfig.Config{}, store)

	response, err := handler.ListLLMProviderConfigs(context.Background(), connect.NewRequest(&agentcomposev1.ListLLMProviderConfigsRequest{}))
	if err != nil {
		t.Fatalf("ListLLMProviderConfigs returned error: %v", err)
	}
	if len(response.Msg.GetProviders()) != 1 || response.Msg.GetProviders()[0].GetProviderId() != "system" {
		t.Fatalf("providers = %#v, want only system provider", response.Msg.GetProviders())
	}
	if !response.Msg.GetProviders()[0].GetApiKeySet() || !response.Msg.GetProviders()[0].GetEditable() {
		t.Fatalf("system provider flags = %#v", response.Msg.GetProviders()[0])
	}
	encoded, err := json.Marshal(response.Msg)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	if strings.Contains(string(encoded), "system-secret") || strings.Contains(string(encoded), "auto-secret") {
		t.Fatalf("list response leaked api key: %s", encoded)
	}

	withAuto, err := handler.ListLLMProviderConfigs(context.Background(), connect.NewRequest(&agentcomposev1.ListLLMProviderConfigsRequest{IncludeAuto: true}))
	if err != nil {
		t.Fatalf("ListLLMProviderConfigs(include_auto) returned error: %v", err)
	}
	if len(withAuto.Msg.GetProviders()) != 2 {
		t.Fatalf("providers with auto = %d, want 2", len(withAuto.Msg.GetProviders()))
	}
	for _, provider := range withAuto.Msg.GetProviders() {
		if provider.GetProviderId() == "auto" && provider.GetEditable() {
			t.Fatalf("automatic provider must be read-only: %#v", provider)
		}
	}
}

func TestConfigHandlerSaveLLMProviderConfigUsesWriteOnlySecretSemantics(t *testing.T) {
	store := newLLMConfigHandlerStore()
	store.items["provider-1"] = testLLMProviderConfig("provider-1", llms.ProviderScopeSystem, "old-secret")
	handler := NewConfigHandler(&appconfig.Config{}, store)
	provider := testLLMProviderProto("provider-1", llms.ProviderScopeSystem, "https://api.example.test", llms.ProviderFamilyOpenAI, llms.APIProtocolResponses)

	response, err := handler.SaveLLMProviderConfig(context.Background(), connect.NewRequest(&agentcomposev1.SaveLLMProviderConfigRequest{
		Provider: provider,
		ApiKey:   "new-secret",
	}))
	if err != nil {
		t.Fatalf("SaveLLMProviderConfig returned error: %v", err)
	}
	if store.preserveAPIKey || store.saved.Provider.APIKey != "new-secret" || !response.Msg.GetProvider().GetApiKeySet() {
		t.Fatalf("save secret state preserve=%v stored=%q response=%#v", store.preserveAPIKey, store.saved.Provider.APIKey, response.Msg.GetProvider())
	}
	encoded, _ := json.Marshal(response.Msg)
	if strings.Contains(string(encoded), "new-secret") {
		t.Fatalf("save response leaked api key: %s", encoded)
	}

	_, err = handler.SaveLLMProviderConfig(context.Background(), connect.NewRequest(&agentcomposev1.SaveLLMProviderConfigRequest{Provider: provider}))
	if err != nil {
		t.Fatalf("preserve SaveLLMProviderConfig returned error: %v", err)
	}
	if !store.preserveAPIKey || store.saved.Provider.APIKey != "new-secret" {
		t.Fatalf("empty api key did not preserve secret: preserve=%v stored=%q", store.preserveAPIKey, store.saved.Provider.APIKey)
	}

	_, err = handler.SaveLLMProviderConfig(context.Background(), connect.NewRequest(&agentcomposev1.SaveLLMProviderConfigRequest{
		Provider:    provider,
		ClearApiKey: true,
	}))
	if err != nil {
		t.Fatalf("clear SaveLLMProviderConfig returned error: %v", err)
	}
	if store.preserveAPIKey || store.saved.Provider.APIKey != "" {
		t.Fatalf("clear api key state preserve=%v stored=%q", store.preserveAPIKey, store.saved.Provider.APIKey)
	}

	provider.Scope = llms.ProviderScopeEnvDefault
	_, err = handler.SaveLLMProviderConfig(context.Background(), connect.NewRequest(&agentcomposev1.SaveLLMProviderConfigRequest{Provider: provider}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("saving auto provider code = %v, want invalid argument; err=%v", connect.CodeOf(err), err)
	}
}

func TestConfigHandlerDeleteLLMProviderConfigRejectsActiveRuntimeTokens(t *testing.T) {
	store := newLLMConfigHandlerStore()
	store.items["provider-1"] = testLLMProviderConfig("provider-1", llms.ProviderScopeSystem, "secret")
	store.activeTokens = 2
	handler := NewConfigHandler(&appconfig.Config{}, store)

	_, err := handler.DeleteLLMProviderConfig(context.Background(), connect.NewRequest(&agentcomposev1.DeleteLLMProviderConfigRequest{ProviderId: "provider-1"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || store.deletedID != "" {
		t.Fatalf("DeleteLLMProviderConfig active token error=%v deleted=%q", err, store.deletedID)
	}
	store.activeTokens = 0
	if _, err := handler.DeleteLLMProviderConfig(context.Background(), connect.NewRequest(&agentcomposev1.DeleteLLMProviderConfigRequest{ProviderId: "provider-1"})); err != nil {
		t.Fatalf("DeleteLLMProviderConfig returned error: %v", err)
	}
	if store.deletedID != "provider-1" {
		t.Fatalf("deleted provider = %q, want provider-1", store.deletedID)
	}
}

func TestConfigHandlerTestLLMProviderConfigReusesSavedKeyAndRedactsFailures(t *testing.T) {
	const apiKey = "saved-secret-key"
	fail := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+apiKey {
			t.Errorf("Authorization = %q", got)
		}
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("path = %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		if fail {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"credential saved-secret-key rejected"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"test","model":"served-model","choices":[{"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}]}`))
	}))
	defer server.Close()

	store := newLLMConfigHandlerStore()
	item := testLLMProviderConfig("provider-1", llms.ProviderScopeSystem, apiKey)
	item.Provider.BaseURL = server.URL
	item.Provider.DefaultWireAPI = llms.APIProtocolChatCompletions
	item.Models[0].WireAPI = ""
	store.items["provider-1"] = item
	handler := NewConfigHandler(&appconfig.Config{LLMTimeout: time.Second}, store)
	request := connect.NewRequest(&agentcomposev1.TestLLMProviderConfigRequest{
		Provider: &agentcomposev1.LLMProviderConfig{ProviderId: "provider-1"},
		ModelId:  "model-1",
	})

	response, err := handler.TestLLMProviderConfig(context.Background(), request)
	if err != nil {
		t.Fatalf("TestLLMProviderConfig returned error: %v", err)
	}
	if !response.Msg.GetOk() || response.Msg.GetError() != "" || response.Msg.GetModel() != "served-model" {
		t.Fatalf("test response = %#v", response.Msg)
	}

	fail = true
	response, err = handler.TestLLMProviderConfig(context.Background(), request)
	if err != nil {
		t.Fatalf("failed TestLLMProviderConfig returned rpc error: %v", err)
	}
	if response.Msg.GetOk() || response.Msg.GetError() == "" || strings.Contains(response.Msg.GetError(), apiKey) {
		t.Fatalf("failed test response = %#v", response.Msg)
	}
}

func TestConfigHandlerTestUnsavedAnthropicProviderDraft(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" || r.Header.Get("x-api-key") != "draft-key" || r.Header.Get("anthropic-version") == "" {
			t.Errorf("anthropic request path=%q key=%q version=%q", r.URL.Path, r.Header.Get("x-api-key"), r.Header.Get("anthropic-version"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"msg","model":"claude-served","content":[{"type":"text","text":"OK"}]}`))
	}))
	defer server.Close()

	handler := NewConfigHandler(&appconfig.Config{LLMTimeout: time.Second}, newLLMConfigHandlerStore())
	provider := testLLMProviderProto("", llms.ProviderScopeSystem, server.URL, llms.ProviderFamilyAnthropic, llms.APIProtocolMessages)
	provider.AuthHeader = "x-api-key"
	provider.AuthScheme = ""
	provider.HeadersJson = `{}`
	provider.Models[0].WireApi = llms.APIProtocolMessages
	response, err := handler.TestLLMProviderConfig(context.Background(), connect.NewRequest(&agentcomposev1.TestLLMProviderConfigRequest{
		Provider: provider,
		ApiKey:   "draft-key",
		ModelId:  "model-1",
	}))
	if err != nil {
		t.Fatalf("TestLLMProviderConfig draft returned error: %v", err)
	}
	if !response.Msg.GetOk() || response.Msg.GetModel() != "claude-served" {
		t.Fatalf("draft test response = %#v", response.Msg)
	}
}

func TestConfigHandlerTestSavedProviderAppliesEmptyDraftAuthScheme(t *testing.T) {
	const apiKey = "saved-anthropic-key"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("x-api-key"); got != apiKey {
			t.Errorf("x-api-key = %q, want raw saved key", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model":"claude-served"}`))
	}))
	defer server.Close()

	store := newLLMConfigHandlerStore()
	store.items["provider-1"] = testLLMProviderConfig("provider-1", llms.ProviderScopeSystem, apiKey)
	provider := testLLMProviderProto("provider-1", llms.ProviderScopeSystem, server.URL, llms.ProviderFamilyAnthropic, llms.APIProtocolMessages)
	provider.AuthHeader = "x-api-key"
	provider.AuthScheme = ""
	provider.Models[0].WireApi = llms.APIProtocolMessages
	response, err := NewConfigHandler(&appconfig.Config{LLMTimeout: time.Second}, store).TestLLMProviderConfig(
		context.Background(),
		connect.NewRequest(&agentcomposev1.TestLLMProviderConfigRequest{Provider: provider, ModelId: "model-1"}),
	)
	if err != nil {
		t.Fatalf("TestLLMProviderConfig() error = %v", err)
	}
	if !response.Msg.GetOk() || response.Msg.GetError() != "" {
		t.Fatalf("test response = %#v", response.Msg)
	}
}

type llmConfigHandlerStore struct {
	ConfigStore
	items          map[string]llms.ProviderConfig
	apiKeys        map[string]string
	saved          llms.ProviderConfig
	preserveAPIKey bool
	activeTokens   int
	deletedID      string
}

func newLLMConfigHandlerStore() *llmConfigHandlerStore {
	return &llmConfigHandlerStore{items: map[string]llms.ProviderConfig{}, apiKeys: map[string]string{}}
}

func (s *llmConfigHandlerStore) ListLLMProviderConfigs(context.Context) ([]llms.ProviderConfig, error) {
	items := make([]llms.ProviderConfig, 0, len(s.items))
	for _, item := range s.items {
		items = append(items, item)
	}
	return items, nil
}

func (s *llmConfigHandlerStore) GetLLMProviderConfig(_ context.Context, id string) (llms.ProviderConfig, error) {
	item, ok := s.items[id]
	if !ok {
		return llms.ProviderConfig{}, domain.ResourceError(domain.ErrNotFound, "llm provider", id, "llm provider not found", nil)
	}
	item.Provider.APIKey = ""
	item.APIKeySet = strings.TrimSpace(s.apiKeys[id]) != "" || item.APIKeySet
	return item, nil
}

func (s *llmConfigHandlerStore) GetLLMProviderAPIKey(_ context.Context, id string) (string, error) {
	if _, ok := s.items[id]; !ok {
		return "", domain.ResourceError(domain.ErrNotFound, "llm provider", id, "llm provider not found", nil)
	}
	if value, ok := s.apiKeys[id]; ok {
		return value, nil
	}
	return s.items[id].Provider.APIKey, nil
}

func (s *llmConfigHandlerStore) SaveSystemLLMProviderConfig(_ context.Context, item llms.ProviderConfig, preserveAPIKey bool) (llms.ProviderConfig, error) {
	s.preserveAPIKey = preserveAPIKey
	if preserveAPIKey && item.Provider.APIKey == "" {
		if existing, ok := s.apiKeys[item.Provider.ID]; ok {
			item.Provider.APIKey = existing
		} else if existing, ok := s.items[item.Provider.ID]; ok {
			item.Provider.APIKey = existing.Provider.APIKey
		}
	}
	item.APIKeySet = strings.TrimSpace(item.Provider.APIKey) != ""
	s.apiKeys[item.Provider.ID] = item.Provider.APIKey
	s.saved = item
	item.Provider.APIKey = ""
	s.items[item.Provider.ID] = item
	return item, nil
}

func (s *llmConfigHandlerStore) DeleteSystemLLMProviderConfig(_ context.Context, id string) error {
	s.deletedID = id
	delete(s.items, id)
	return nil
}

func (s *llmConfigHandlerStore) CountActiveLLMFacadeTokensForProvider(context.Context, string) (int, error) {
	return s.activeTokens, nil
}

func testLLMProviderConfig(id, scope, apiKey string) llms.ProviderConfig {
	now := time.Date(2026, 7, 14, 12, 0, 0, 0, time.UTC)
	return llms.ProviderConfig{
		Provider: llms.Provider{
			ID:             id,
			Name:           id,
			ProviderType:   llms.ProviderFamilyOpenAI,
			DefaultWireAPI: llms.APIProtocolResponses,
			BaseURL:        "https://api.example.test",
			APIKey:         apiKey,
			AuthHeader:     "Authorization",
			AuthScheme:     "Bearer",
			HeadersJSON:    `{}`,
			Weight:         10,
			Enabled:        true,
			Scope:          scope,
			CreatedAt:      now,
			UpdatedAt:      now,
		},
		Models: []llms.ProviderModelConfig{{
			Model:  llms.Model{ID: "model-1", Name: "model-1", DefaultModel: true, Enabled: true, Scope: scope},
			Weight: 10,
		}},
		APIKeySet: strings.TrimSpace(apiKey) != "",
	}
}

func testLLMProviderProto(id, scope, baseURL, providerType, wireAPI string) *agentcomposev1.LLMProviderConfig {
	return &agentcomposev1.LLMProviderConfig{
		ProviderId:     id,
		Name:           "Provider",
		ProviderType:   providerType,
		DefaultWireApi: wireAPI,
		BaseUrl:        baseURL,
		AuthHeader:     "Authorization",
		AuthScheme:     "Bearer",
		HeadersJson:    `{}`,
		Weight:         10,
		Enabled:        true,
		Scope:          scope,
		Models: []*agentcomposev1.LLMProviderModelConfig{{
			ModelId:      "model-1",
			Name:         "model-1",
			DefaultModel: true,
			Enabled:      true,
			Weight:       10,
			Scope:        scope,
		}},
	}
}
