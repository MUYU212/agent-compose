package configstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"agent-compose/pkg/llms"
	domain "agent-compose/pkg/model"
)

func TestLLMProviderManagementCredentialLifecycle(t *testing.T) {
	ctx := context.Background()
	store := newLLMManagementStore(t)
	config := llmManagementProvider("provider-1", "model-1")
	config.Provider.APIKey = "first-secret"

	saved, err := store.SaveSystemLLMProviderConfig(ctx, config, false)
	if err != nil {
		t.Fatalf("SaveSystemLLMProviderConfig() error = %v", err)
	}
	if saved.Provider.APIKey != "" || !saved.APIKeySet {
		t.Fatalf("saved credential projection = key %q, set %v", saved.Provider.APIKey, saved.APIKeySet)
	}
	if key, err := store.GetLLMProviderAPIKey(ctx, config.Provider.ID); err != nil || key != "first-secret" {
		t.Fatalf("GetLLMProviderAPIKey() = %q, %v", key, err)
	}

	config.Provider.APIKey = ""
	if _, err := store.SaveSystemLLMProviderConfig(ctx, config, true); err != nil {
		t.Fatalf("preserve credential: %v", err)
	}
	if key, _ := store.GetLLMProviderAPIKey(ctx, config.Provider.ID); key != "first-secret" {
		t.Fatalf("preserved credential = %q", key)
	}

	cleared, err := store.SaveSystemLLMProviderConfig(ctx, config, false)
	if err != nil {
		t.Fatalf("clear credential: %v", err)
	}
	if cleared.APIKeySet {
		t.Fatal("cleared credential still reported as configured")
	}
	if key, _ := store.GetLLMProviderAPIKey(ctx, config.Provider.ID); key != "" {
		t.Fatalf("cleared credential = %q", key)
	}
}

func TestLLMProviderManagementProtectsAutomaticProvidersAndActiveTokens(t *testing.T) {
	ctx := context.Background()
	store := newLLMManagementStore(t)
	automatic := llmManagementProvider("automatic", "auto-model")
	automatic.Provider.Scope = llms.ProviderScopeEnvDefault
	automatic.Models[0].Model.Scope = llms.ProviderScopeEnvDefault
	if err := store.UpsertDefaultLLMConfig(ctx, automatic.Provider, automatic.Models[0].Model); err != nil {
		t.Fatalf("seed automatic provider: %v", err)
	}
	if _, err := store.SaveSystemLLMProviderConfig(ctx, llmManagementProvider("automatic", "auto-model"), true); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("overwrite automatic provider error = %v, want conflict", err)
	}
	if err := store.DeleteSystemLLMProviderConfig(ctx, "automatic"); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("delete automatic provider error = %v, want conflict", err)
	}

	managed := llmManagementProvider("managed", "managed-model")
	if _, err := store.SaveSystemLLMProviderConfig(ctx, managed, false); err != nil {
		t.Fatalf("seed managed provider: %v", err)
	}
	rawToken := "active-runtime-token"
	hash, fingerprint := llms.HashFacadeToken(rawToken)
	if err := store.SaveLLMFacadeToken(ctx, llms.FacadeToken{
		TokenHash:        hash,
		TokenFingerprint: fingerprint,
		SandboxID:        "sandbox-1",
		ProviderID:       managed.Provider.ID,
		IssuedAt:         time.Now().UTC(),
		ExpiresAt:        time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatalf("seed facade token: %v", err)
	}
	if err := store.DeleteSystemLLMProviderConfig(ctx, managed.Provider.ID); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("delete provider with active token error = %v, want conflict", err)
	}
	if err := store.DeleteLLMFacadeToken(ctx, rawToken); err != nil {
		t.Fatalf("remove facade token: %v", err)
	}
	if err := store.DeleteSystemLLMProviderConfig(ctx, managed.Provider.ID); err != nil {
		t.Fatalf("delete unused provider: %v", err)
	}
}

func TestLLMProviderManagementKeepsSharedModelsAndRedactsLists(t *testing.T) {
	ctx := context.Background()
	store := newLLMManagementStore(t)
	first := llmManagementProvider("first", "shared-model")
	second := llmManagementProvider("second", "shared-model")
	first.Provider.APIKey = "first-secret"
	second.Provider.APIKey = "second-secret"
	if _, err := store.SaveSystemLLMProviderConfig(ctx, first, false); err != nil {
		t.Fatalf("save first provider: %v", err)
	}
	if _, err := store.SaveSystemLLMProviderConfig(ctx, second, false); err != nil {
		t.Fatalf("save second provider: %v", err)
	}
	items, err := store.ListLLMProviderConfigs(ctx)
	if err != nil {
		t.Fatalf("ListLLMProviderConfigs() error = %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("provider count = %d, want 2", len(items))
	}
	for _, item := range items {
		if item.Provider.APIKey != "" || !item.APIKeySet {
			t.Fatalf("provider %s leaked or lost credential state: key=%q set=%v", item.Provider.ID, item.Provider.APIKey, item.APIKeySet)
		}
	}
	if err := store.DeleteSystemLLMProviderConfig(ctx, first.Provider.ID); err != nil {
		t.Fatalf("delete first provider: %v", err)
	}
	var associations int
	if err := store.DB().QueryRowContext(ctx, `SELECT COUNT(1) FROM llm_provider_model WHERE provider_id = ? AND model_id = ?`, second.Provider.ID, "shared-model").Scan(&associations); err != nil {
		t.Fatalf("query surviving model association: %v", err)
	}
	if associations != 1 {
		t.Fatalf("surviving model associations = %d, want 1", associations)
	}
}

func newLLMManagementStore(t *testing.T) *ConfigStore {
	t.Helper()
	db := newMemoryDB(t)
	db.SetMaxOpenConns(1)
	store := FromDB(db)
	if err := store.ensureLLMSchema(context.Background()); err != nil {
		t.Fatalf("ensureLLMSchema() error = %v", err)
	}
	return store
}

func llmManagementProvider(providerID, modelID string) llms.ProviderConfig {
	return llms.ProviderConfig{
		Provider: llms.Provider{
			ID:             providerID,
			Name:           providerID,
			ProviderType:   llms.ProviderFamilyOpenAI,
			DefaultWireAPI: llms.APIProtocolResponses,
			BaseURL:        "https://api.example.test",
			AuthHeader:     "Authorization",
			AuthScheme:     "Bearer",
			HeadersJSON:    `{}`,
			Weight:         10,
			Enabled:        true,
			Scope:          llms.ProviderScopeSystem,
		},
		Models: []llms.ProviderModelConfig{{
			Model: llms.Model{
				ID:      modelID,
				Name:    modelID,
				Enabled: true,
				Scope:   llms.ProviderScopeSystem,
			},
			Weight: 10,
		}},
	}
}
