package configstore

import (
	"agent-compose/pkg/llms"
	domain "agent-compose/pkg/model"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
)

// llmStore owns LLM provider/model configuration and facade tokens.
type llmStore struct {
	db *sql.DB
}

func (s *llmStore) ensureLLMSchema(ctx context.Context) error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS llm_provider (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			provider_type TEXT NOT NULL DEFAULT 'openai_compatible',
			default_wire_api TEXT NOT NULL DEFAULT 'responses',
			base_url TEXT NOT NULL,
			api_key TEXT NOT NULL DEFAULT '',
			auth_header TEXT NOT NULL DEFAULT 'Authorization',
			auth_scheme TEXT NOT NULL DEFAULT 'Bearer',
			headers_json TEXT NOT NULL DEFAULT '{}',
			weight INTEGER NOT NULL DEFAULT 10,
			enabled INTEGER NOT NULL DEFAULT 1,
			scope TEXT NOT NULL DEFAULT 'system',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS llm_model (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			description TEXT NOT NULL DEFAULT '',
			default_model INTEGER NOT NULL DEFAULT 0,
			enabled INTEGER NOT NULL DEFAULT 1,
			scope TEXT NOT NULL DEFAULT 'system',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS llm_provider_model (
			provider_id TEXT NOT NULL,
			model_id TEXT NOT NULL,
			wire_api TEXT NOT NULL DEFAULT '',
			weight INTEGER NOT NULL DEFAULT 10,
			PRIMARY KEY(provider_id, model_id)
		);`,
		`CREATE TABLE IF NOT EXISTS llm_facade_token (
			token_hash TEXT PRIMARY KEY,
			sandbox_id TEXT NOT NULL,
			token_fingerprint TEXT NOT NULL,
			model TEXT NOT NULL DEFAULT '',
			provider_id TEXT NOT NULL DEFAULT '',
			wire_api TEXT NOT NULL DEFAULT '',
			source TEXT NOT NULL DEFAULT '',
			run_id TEXT NOT NULL DEFAULT '',
			issued_at INTEGER NOT NULL,
			expires_at INTEGER NOT NULL,
			revoked_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_llm_facade_token_sandbox ON llm_facade_token(sandbox_id, revoked_at, expires_at);`,
	}
	for _, stmt := range statements {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("create llm schema: %w", err)
		}
	}
	if err := ensureColumn(ctx, s.db, "llm_provider", "use_generic_responses_text_parts", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return fmt.Errorf("ensure llm provider generic responses text parts column: %w", err)
	}
	// Older databases did not enforce the global default-model invariant. Keep
	// the most recently updated default before adding the partial unique index.
	if _, err := s.db.ExecContext(ctx, `UPDATE llm_model
		SET default_model = 0
		WHERE default_model != 0
		  AND id != COALESCE((SELECT id FROM llm_model WHERE default_model != 0 ORDER BY updated_at DESC, id ASC LIMIT 1), '')`); err != nil {
		return fmt.Errorf("normalize default llm models: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_llm_model_single_default ON llm_model(default_model) WHERE default_model != 0`); err != nil {
		return fmt.Errorf("ensure single default llm model index: %w", err)
	}
	return nil
}

func (s *llmStore) HasLLMProviders(ctx context.Context) (bool, error) {
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM llm_provider`).Scan(&count); err != nil {
		return false, fmt.Errorf("count llm providers: %w", err)
	}
	return count > 0, nil
}

func (s *llmStore) UpsertDefaultLLMConfig(ctx context.Context, provider llms.Provider, model llms.Model) error {
	now := time.Now().UTC().Unix()
	var ok bool
	provider, model, ok = llms.NormalizeDefaultConfig(provider, model)
	if !ok {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin llm default config tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO llm_provider(id, name, provider_type, default_wire_api, base_url, api_key, auth_header, auth_scheme, headers_json, use_generic_responses_text_parts, weight, enabled, scope, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET name = excluded.name, provider_type = excluded.provider_type, default_wire_api = excluded.default_wire_api, base_url = excluded.base_url, api_key = excluded.api_key, auth_header = excluded.auth_header, auth_scheme = excluded.auth_scheme, headers_json = excluded.headers_json, use_generic_responses_text_parts = excluded.use_generic_responses_text_parts, weight = excluded.weight, enabled = excluded.enabled, scope = excluded.scope, updated_at = excluded.updated_at`, provider.ID, provider.Name, provider.ProviderType, provider.DefaultWireAPI, provider.BaseURL, provider.APIKey, provider.AuthHeader, provider.AuthScheme, provider.HeadersJSON, BoolToInt(provider.UseGenericResponsesTextParts), provider.Weight, provider.Scope, now, now); err != nil {
		return fmt.Errorf("insert default llm provider: %w", err)
	}
	if model.DefaultModel {
		if _, err := tx.ExecContext(ctx, `UPDATE llm_model SET default_model = 0 WHERE default_model != 0`); err != nil {
			return fmt.Errorf("reset default llm models: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO llm_model(id, name, description, default_model, enabled, scope, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET name = excluded.name, description = excluded.description, default_model = excluded.default_model, enabled = excluded.enabled, scope = excluded.scope, updated_at = excluded.updated_at`, model.ID, model.Name, model.Description, BoolToInt(model.DefaultModel), BoolToInt(model.Enabled), model.Scope, now, now); err != nil {
		return fmt.Errorf("insert default llm model: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO llm_provider_model(provider_id, model_id, wire_api, weight)
		VALUES(?, ?, '', 10)
		ON CONFLICT(provider_id, model_id) DO NOTHING`, provider.ID, model.ID); err != nil {
		return fmt.Errorf("insert default llm provider model: %w", err)
	}
	return tx.Commit()
}

func (s *llmStore) ListEnabledLLMProviders(ctx context.Context) ([]llms.Provider, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, provider_type, default_wire_api, base_url, api_key, auth_header, auth_scheme, headers_json, use_generic_responses_text_parts, weight, enabled, scope, created_at, updated_at FROM llm_provider WHERE enabled != 0 ORDER BY weight ASC, id ASC`)
	if err != nil {
		return nil, fmt.Errorf("query llm providers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var providers []llms.Provider
	for rows.Next() {
		item, err := llms.ScanProvider(rows.Scan)
		if err != nil {
			return nil, err
		}
		providers = append(providers, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate llm providers: %w", err)
	}
	return providers, nil
}

func (s *llmStore) ListEnabledLLMModels(ctx context.Context) ([]llms.Model, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, description, default_model, enabled, scope, created_at, updated_at FROM llm_model WHERE enabled != 0 ORDER BY default_model DESC, id ASC`)
	if err != nil {
		return nil, fmt.Errorf("query llm models: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var models []llms.Model
	for rows.Next() {
		item, err := llms.ScanModel(rows.Scan)
		if err != nil {
			return nil, err
		}
		models = append(models, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate llm models: %w", err)
	}
	return models, nil
}

const llmProviderSelectColumns = `id, name, provider_type, default_wire_api, base_url, api_key, auth_header, auth_scheme, headers_json, use_generic_responses_text_parts, weight, enabled, scope, created_at, updated_at`

// ListLLMProviderConfigs returns provider configurations that are safe to show
// in system management. Per-session providers are runtime implementation
// details and must never appear in this list.
func (s *llmStore) ListLLMProviderConfigs(ctx context.Context) ([]llms.ProviderConfig, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+llmProviderSelectColumns+`
		FROM llm_provider
		WHERE scope IN (?, ?)
		ORDER BY CASE scope WHEN ? THEN 0 ELSE 1 END, weight ASC, id ASC`, llms.ProviderScopeSystem, llms.ProviderScopeEnvDefault, llms.ProviderScopeSystem)
	if err != nil {
		return nil, fmt.Errorf("query managed llm providers: %w", err)
	}

	configs := make([]llms.ProviderConfig, 0)
	for rows.Next() {
		provider, err := llms.ScanProvider(rows.Scan)
		if err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan managed llm provider: %w", err)
		}
		apiKeySet := strings.TrimSpace(provider.APIKey) != ""
		provider.APIKey = ""
		configs = append(configs, llms.ProviderConfig{Provider: provider, APIKeySet: apiKeySet})
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate managed llm providers: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close managed llm provider rows: %w", err)
	}

	for index := range configs {
		models, err := s.listLLMProviderModelConfigs(ctx, configs[index].Provider.ID)
		if err != nil {
			return nil, err
		}
		configs[index].Models = models
		count, err := s.CountActiveLLMFacadeTokensForProvider(ctx, configs[index].Provider.ID)
		if err != nil {
			return nil, err
		}
		configs[index].ActiveFacadeTokenCount = count
	}
	return configs, nil
}

// GetLLMProviderConfig returns one system-manageable provider configuration.
// APIKey is always redacted; APIKeySet reports whether a stored credential is
// present.
func (s *llmStore) GetLLMProviderConfig(ctx context.Context, providerID string) (llms.ProviderConfig, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return llms.ProviderConfig{}, domain.ResourceError(domain.ErrInvalidArgument, "llm provider", providerID, "llm provider id is required", nil)
	}
	provider, err := llms.ScanProvider(s.db.QueryRowContext(ctx, `SELECT `+llmProviderSelectColumns+`
		FROM llm_provider WHERE id = ? AND scope IN (?, ?)`, providerID, llms.ProviderScopeSystem, llms.ProviderScopeEnvDefault).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return llms.ProviderConfig{}, domain.ResourceError(domain.ErrNotFound, "llm provider", providerID, fmt.Sprintf("llm provider %s not found", providerID), err)
	}
	if err != nil {
		return llms.ProviderConfig{}, fmt.Errorf("get managed llm provider: %w", err)
	}
	apiKeySet := strings.TrimSpace(provider.APIKey) != ""
	provider.APIKey = ""
	models, err := s.listLLMProviderModelConfigs(ctx, providerID)
	if err != nil {
		return llms.ProviderConfig{}, err
	}
	count, err := s.CountActiveLLMFacadeTokensForProvider(ctx, providerID)
	if err != nil {
		return llms.ProviderConfig{}, err
	}
	return llms.ProviderConfig{
		Provider:               provider,
		Models:                 models,
		APIKeySet:              apiKeySet,
		ActiveFacadeTokenCount: count,
	}, nil
}

// GetLLMProviderAPIKey returns a provider credential for an internal operation
// such as a connectivity check. Management projections must continue to use
// GetLLMProviderConfig, which always redacts this value.
func (s *llmStore) GetLLMProviderAPIKey(ctx context.Context, providerID string) (string, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return "", domain.ResourceError(domain.ErrInvalidArgument, "llm provider", providerID, "llm provider id is required", nil)
	}
	var apiKey string
	if err := s.db.QueryRowContext(ctx, `SELECT api_key FROM llm_provider WHERE id = ? AND scope IN (?, ?)`,
		providerID, llms.ProviderScopeSystem, llms.ProviderScopeEnvDefault).Scan(&apiKey); errors.Is(err, sql.ErrNoRows) {
		return "", domain.ResourceError(domain.ErrNotFound, "llm provider", providerID, fmt.Sprintf("llm provider %s not found", providerID), err)
	} else if err != nil {
		return "", fmt.Errorf("get llm provider credential: %w", err)
	}
	return apiKey, nil
}

func (s *llmStore) listLLMProviderModelConfigs(ctx context.Context, providerID string) ([]llms.ProviderModelConfig, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT m.id, m.name, m.description, m.default_model, m.enabled, m.scope, m.created_at, m.updated_at,
		pm.wire_api, pm.weight
		FROM llm_provider_model pm
		JOIN llm_model m ON m.id = pm.model_id
		WHERE pm.provider_id = ?
		ORDER BY pm.weight ASC, m.default_model DESC, m.id ASC`, strings.TrimSpace(providerID))
	if err != nil {
		return nil, fmt.Errorf("query llm provider models: %w", err)
	}
	defer func() { _ = rows.Close() }()

	models := make([]llms.ProviderModelConfig, 0)
	for rows.Next() {
		var model llms.Model
		var defaultModel, enabled int
		var createdAt, updatedAt int64
		var wireAPI string
		var weight int
		if err := rows.Scan(&model.ID, &model.Name, &model.Description, &defaultModel, &enabled, &model.Scope, &createdAt, &updatedAt, &wireAPI, &weight); err != nil {
			return nil, fmt.Errorf("scan llm provider model: %w", err)
		}
		model.DefaultModel = defaultModel != 0
		model.Enabled = enabled != 0
		model.CreatedAt = time.Unix(createdAt, 0).UTC()
		model.UpdatedAt = time.Unix(updatedAt, 0).UTC()
		wireAPI = strings.TrimSpace(wireAPI)
		if wireAPI != "" {
			wireAPI = llms.NormalizeWireAPI(wireAPI)
		}
		models = append(models, llms.ProviderModelConfig{Model: model, WireAPI: wireAPI, Weight: weight})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate llm provider models: %w", err)
	}
	return models, nil
}

// SaveSystemLLMProviderConfig creates or replaces a system-owned provider and
// its complete model association set. If preserveAPIKey is true, an empty
// incoming APIKey keeps the credential already stored for an existing
// provider. Passing preserveAPIKey=false with an empty APIKey explicitly
// clears it.
func (s *llmStore) SaveSystemLLMProviderConfig(ctx context.Context, config llms.ProviderConfig, preserveAPIKey bool) (llms.ProviderConfig, error) {
	normalized, err := normalizeSystemLLMProviderConfig(config)
	if err != nil {
		return llms.ProviderConfig{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return llms.ProviderConfig{}, fmt.Errorf("begin save llm provider tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var storedAPIKey, storedScope string
	err = tx.QueryRowContext(ctx, `SELECT api_key, scope FROM llm_provider WHERE id = ?`, normalized.Provider.ID).Scan(&storedAPIKey, &storedScope)
	switch {
	case err == nil && strings.TrimSpace(storedScope) != llms.ProviderScopeSystem:
		return llms.ProviderConfig{}, domain.ResourceError(domain.ErrConflict, "llm provider", normalized.Provider.ID, fmt.Sprintf("llm provider %s is managed by %s and cannot be overwritten", normalized.Provider.ID, storedScope), nil)
	case err != nil && !errors.Is(err, sql.ErrNoRows):
		return llms.ProviderConfig{}, fmt.Errorf("query existing llm provider: %w", err)
	}
	if err == nil && preserveAPIKey && normalized.Provider.APIKey == "" {
		normalized.Provider.APIKey = storedAPIKey
	}

	now := time.Now().UTC().Unix()
	provider := normalized.Provider
	if _, err := tx.ExecContext(ctx, `INSERT INTO llm_provider(id, name, provider_type, default_wire_api, base_url, api_key, auth_header, auth_scheme, headers_json, use_generic_responses_text_parts, weight, enabled, scope, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET name = excluded.name, provider_type = excluded.provider_type, default_wire_api = excluded.default_wire_api, base_url = excluded.base_url, api_key = excluded.api_key, auth_header = excluded.auth_header, auth_scheme = excluded.auth_scheme, headers_json = excluded.headers_json, use_generic_responses_text_parts = excluded.use_generic_responses_text_parts, weight = excluded.weight, enabled = excluded.enabled, scope = excluded.scope, updated_at = excluded.updated_at`,
		provider.ID, provider.Name, provider.ProviderType, provider.DefaultWireAPI, provider.BaseURL, provider.APIKey, provider.AuthHeader, provider.AuthScheme, provider.HeadersJSON, BoolToInt(provider.UseGenericResponsesTextParts), provider.Weight, BoolToInt(provider.Enabled), provider.Scope, now, now); err != nil {
		return llms.ProviderConfig{}, fmt.Errorf("save llm provider: %w", err)
	}

	if normalizedConfigHasDefaultModel(normalized) {
		if _, err := tx.ExecContext(ctx, `UPDATE llm_model SET default_model = 0 WHERE default_model != 0`); err != nil {
			return llms.ProviderConfig{}, fmt.Errorf("reset default llm models: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM llm_provider_model WHERE provider_id = ?`, provider.ID); err != nil {
		return llms.ProviderConfig{}, fmt.Errorf("reset llm provider model associations: %w", err)
	}
	for _, item := range normalized.Models {
		model := item.Model
		if _, err := tx.ExecContext(ctx, `INSERT INTO llm_model(id, name, description, default_model, enabled, scope, created_at, updated_at)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET name = excluded.name, description = excluded.description, default_model = excluded.default_model, enabled = excluded.enabled, scope = excluded.scope, updated_at = excluded.updated_at`,
			model.ID, model.Name, model.Description, BoolToInt(model.DefaultModel), BoolToInt(model.Enabled), model.Scope, now, now); err != nil {
			return llms.ProviderConfig{}, fmt.Errorf("save llm model %s: %w", model.ID, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO llm_provider_model(provider_id, model_id, wire_api, weight) VALUES(?, ?, ?, ?)`, provider.ID, model.ID, item.WireAPI, item.Weight); err != nil {
			return llms.ProviderConfig{}, fmt.Errorf("save llm provider model %s: %w", model.ID, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM llm_model WHERE NOT EXISTS (SELECT 1 FROM llm_provider_model pm WHERE pm.model_id = llm_model.id)`); err != nil {
		return llms.ProviderConfig{}, fmt.Errorf("delete orphaned llm models: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return llms.ProviderConfig{}, fmt.Errorf("commit save llm provider: %w", err)
	}
	return s.GetLLMProviderConfig(ctx, provider.ID)
}

func normalizedConfigHasDefaultModel(config llms.ProviderConfig) bool {
	for _, item := range config.Models {
		if item.Model.DefaultModel {
			return true
		}
	}
	return false
}

func normalizeSystemLLMProviderConfig(config llms.ProviderConfig) (llms.ProviderConfig, error) {
	provider := config.Provider
	provider.ID = strings.TrimSpace(provider.ID)
	if provider.ID == "" {
		provider.ID = uuid.NewString()
	}
	provider.Name = strings.TrimSpace(provider.Name)
	if provider.Name == "" {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, "llm provider name is required", nil)
	}
	provider.ProviderType = llms.NormalizeProviderType(provider.ProviderType)
	if provider.ProviderType != llms.ProviderFamilyOpenAI && provider.ProviderType != llms.ProviderFamilyAnthropic {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, fmt.Sprintf("unsupported llm provider family %q", provider.ProviderType), nil)
	}
	provider.DefaultWireAPI = llms.NormalizeWireAPI(provider.DefaultWireAPI)
	if err := validateLLMWireAPI(provider.ProviderType, provider.DefaultWireAPI); err != nil {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, err.Error(), nil)
	}
	if provider.ProviderType == llms.ProviderFamilyAnthropic {
		provider.BaseURL = llms.NormalizeAnthropicAPIBaseURL(provider.BaseURL)
	} else {
		provider.BaseURL = llms.NormalizeAPIBaseURL(provider.BaseURL, provider.DefaultWireAPI)
	}
	if err := validateLLMBaseURL(provider.BaseURL); err != nil {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, err.Error(), err)
	}
	provider.APIKey = strings.TrimSpace(provider.APIKey)
	provider.AuthHeader = strings.TrimSpace(provider.AuthHeader)
	if provider.AuthHeader == "" {
		provider.AuthHeader = "Authorization"
	}
	var err error
	provider.AuthHeader, err = domain.NormalizeHTTPHeaderName(provider.AuthHeader)
	if err != nil {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, "invalid llm provider auth header", err)
	}
	provider.AuthScheme = strings.TrimSpace(provider.AuthScheme)
	if provider.AuthScheme == "" && strings.EqualFold(provider.AuthHeader, "Authorization") {
		provider.AuthScheme = "Bearer"
	}
	if strings.ContainsAny(provider.AuthScheme, "\r\n") {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, "llm provider auth scheme contains a line break", nil)
	}
	provider.HeadersJSON, err = normalizeLLMHeadersJSON(provider.HeadersJSON, provider.AuthHeader)
	if err != nil {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, "invalid llm provider headers", err)
	}
	if provider.Weight == 0 {
		provider.Weight = 10
	}
	if provider.Weight < 0 {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, "llm provider weight must not be negative", nil)
	}
	provider.Scope = llms.ProviderScopeSystem

	models := make([]llms.ProviderModelConfig, 0, len(config.Models))
	seenModels := make(map[string]struct{}, len(config.Models))
	defaultCount := 0
	for _, item := range config.Models {
		model := item.Model
		model.ID = strings.TrimSpace(model.ID)
		model.Name = strings.TrimSpace(model.Name)
		if model.ID == "" {
			model.ID = model.Name
		}
		if model.Name == "" {
			model.Name = model.ID
		}
		if model.ID == "" {
			return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, "llm model id is required", nil)
		}
		if _, exists := seenModels[model.ID]; exists {
			return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, fmt.Sprintf("duplicate llm model %q", model.ID), nil)
		}
		seenModels[model.ID] = struct{}{}
		model.Description = strings.TrimSpace(model.Description)
		model.Scope = llms.ProviderScopeSystem
		if model.DefaultModel {
			defaultCount++
		}
		item.Model = model
		item.WireAPI = strings.TrimSpace(item.WireAPI)
		if item.WireAPI != "" {
			item.WireAPI = llms.NormalizeWireAPI(item.WireAPI)
			if err := validateLLMWireAPI(provider.ProviderType, item.WireAPI); err != nil {
				return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, fmt.Sprintf("model %s: %s", model.ID, err), nil)
			}
		}
		if item.Weight == 0 {
			item.Weight = 10
		}
		if item.Weight < 0 {
			return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, fmt.Sprintf("model %s weight must not be negative", model.ID), nil)
		}
		models = append(models, item)
	}
	if defaultCount > 1 {
		return llms.ProviderConfig{}, invalidLLMProviderConfig(provider.ID, "only one llm model may be the global default", nil)
	}

	config.Provider = provider
	config.Models = models
	config.APIKeySet = provider.APIKey != ""
	config.ActiveFacadeTokenCount = 0
	return config, nil
}

func invalidLLMProviderConfig(providerID, reason string, cause error) error {
	return domain.ResourceError(domain.ErrInvalidArgument, "llm provider", strings.TrimSpace(providerID), reason, cause)
}

func validateLLMWireAPI(providerFamily, wireAPI string) error {
	switch providerFamily {
	case llms.ProviderFamilyOpenAI:
		if wireAPI == llms.APIProtocolResponses || wireAPI == llms.APIProtocolChatCompletions {
			return nil
		}
	case llms.ProviderFamilyAnthropic:
		if wireAPI == llms.APIProtocolMessages {
			return nil
		}
	}
	return fmt.Errorf("wire API %q is not supported by provider family %q", wireAPI, providerFamily)
}

func validateLLMBaseURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("llm provider base URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("parse llm provider base URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("llm provider base URL must use http or https")
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return fmt.Errorf("llm provider base URL must include a host")
	}
	if parsed.User != nil {
		return fmt.Errorf("llm provider base URL must not include user credentials")
	}
	if parsed.Fragment != "" {
		return fmt.Errorf("llm provider base URL must not include a fragment")
	}
	return nil
}

func normalizeLLMHeadersJSON(raw, authHeader string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "{}", nil
	}
	normalized, err := domain.NormalizeJSONDocument(raw)
	if err != nil {
		return "", err
	}
	headers := map[string]string{}
	if err := json.Unmarshal([]byte(normalized), &headers); err != nil {
		return "", fmt.Errorf("headers must be a JSON object with string values: %w", err)
	}
	if headers == nil {
		return "", fmt.Errorf("headers must be a JSON object")
	}
	for name, value := range headers {
		normalizedName, err := domain.NormalizeHTTPHeaderName(name)
		if err != nil || normalizedName == "" {
			return "", fmt.Errorf("invalid header name %q", name)
		}
		if llms.ForbiddenProviderHeader(normalizedName, authHeader) {
			return "", fmt.Errorf("header %q is managed by the provider runtime", normalizedName)
		}
		if strings.ContainsAny(value, "\r\n") {
			return "", fmt.Errorf("header %q contains a line break", normalizedName)
		}
	}
	return normalized, nil
}

// CountActiveLLMFacadeTokensForProvider reports tokens that are neither
// revoked nor expired. expires_at=0 denotes a token without an expiry.
func (s *llmStore) CountActiveLLMFacadeTokensForProvider(ctx context.Context, providerID string) (int, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return 0, domain.ResourceError(domain.ErrInvalidArgument, "llm provider", providerID, "llm provider id is required", nil)
	}
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM llm_facade_token
		WHERE provider_id = ? AND revoked_at = 0 AND (expires_at = 0 OR expires_at > ?)`, providerID, time.Now().UTC().Unix()).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active llm facade tokens for provider: %w", err)
	}
	return count, nil
}

// DeleteSystemLLMProviderConfig deletes a system-owned provider after proving
// no live facade token still references it. Provider/model associations and
// models that no longer belong to any provider are removed atomically.
func (s *llmStore) DeleteSystemLLMProviderConfig(ctx context.Context, providerID string) error {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return domain.ResourceError(domain.ErrInvalidArgument, "llm provider", providerID, "llm provider id is required", nil)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete llm provider tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var scope string
	if err := tx.QueryRowContext(ctx, `SELECT scope FROM llm_provider WHERE id = ?`, providerID).Scan(&scope); errors.Is(err, sql.ErrNoRows) {
		return domain.ResourceError(domain.ErrNotFound, "llm provider", providerID, fmt.Sprintf("llm provider %s not found", providerID), err)
	} else if err != nil {
		return fmt.Errorf("query llm provider before delete: %w", err)
	}
	if strings.TrimSpace(scope) != llms.ProviderScopeSystem {
		return domain.ResourceError(domain.ErrConflict, "llm provider", providerID, fmt.Sprintf("llm provider %s is managed by %s and cannot be deleted", providerID, scope), nil)
	}
	var activeTokens int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(1) FROM llm_facade_token
		WHERE provider_id = ? AND revoked_at = 0 AND (expires_at = 0 OR expires_at > ?)`, providerID, time.Now().UTC().Unix()).Scan(&activeTokens); err != nil {
		return fmt.Errorf("count active llm facade tokens before delete: %w", err)
	}
	if activeTokens > 0 {
		return domain.ResourceError(domain.ErrConflict, "llm provider", providerID, fmt.Sprintf("llm provider %s is referenced by %d active facade token(s)", providerID, activeTokens), nil)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM llm_provider_model WHERE provider_id = ?`, providerID); err != nil {
		return fmt.Errorf("delete llm provider model associations: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM llm_provider WHERE id = ?`, providerID); err != nil {
		return fmt.Errorf("delete llm provider: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM llm_model WHERE NOT EXISTS (SELECT 1 FROM llm_provider_model pm WHERE pm.model_id = llm_model.id)`); err != nil {
		return fmt.Errorf("delete orphaned llm models: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete llm provider: %w", err)
	}
	return nil
}

func (s *llmStore) LLMProviderModelWireAPI(ctx context.Context, providerID, modelID string) (string, bool, error) {
	var wireAPI string
	err := s.db.QueryRowContext(ctx, `SELECT wire_api FROM llm_provider_model WHERE provider_id = ? AND model_id = ?`, strings.TrimSpace(providerID), strings.TrimSpace(modelID)).Scan(&wireAPI)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("query llm provider model: %w", err)
	}
	wireAPI = strings.TrimSpace(wireAPI)
	if wireAPI == "" {
		return "", true, nil
	}
	return llms.NormalizeWireAPI(wireAPI), true, nil
}

func (s *llmStore) SaveLLMFacadeToken(ctx context.Context, token llms.FacadeToken) error {
	if strings.TrimSpace(token.TokenHash) == "" || strings.TrimSpace(token.SandboxID) == "" {
		return fmt.Errorf("llm facade token hash and sandbox id are required")
	}
	if token.IssuedAt.IsZero() {
		token.IssuedAt = time.Now().UTC()
	}
	revokedAt := int64(0)
	if !token.RevokedAt.IsZero() {
		revokedAt = token.RevokedAt.Unix()
	}
	expiresAt := int64(0)
	if !token.ExpiresAt.IsZero() {
		expiresAt = token.ExpiresAt.Unix()
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO llm_facade_token(token_hash, sandbox_id, token_fingerprint, model, provider_id, wire_api, source, run_id, issued_at, expires_at, revoked_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(token_hash) DO UPDATE SET sandbox_id = excluded.sandbox_id, token_fingerprint = excluded.token_fingerprint, model = excluded.model, provider_id = excluded.provider_id, wire_api = excluded.wire_api, source = excluded.source, run_id = excluded.run_id, issued_at = excluded.issued_at, expires_at = excluded.expires_at, revoked_at = excluded.revoked_at`,
		token.TokenHash, token.SandboxID, token.TokenFingerprint, token.Model, token.ProviderID, token.WireAPI, token.Source, token.RunID, token.IssuedAt.Unix(), expiresAt, revokedAt)
	if err != nil {
		return fmt.Errorf("save llm facade token: %w", err)
	}
	return nil
}

// DeleteLLMFacadeToken removes a single facade token by its raw value. It is used
// to retire a per-run agent token as soon as that run completes, so live tokens
// never accumulate over the lifetime of a long-running session.
func (s *llmStore) DeleteLLMFacadeToken(ctx context.Context, rawToken string) error {
	if strings.TrimSpace(rawToken) == "" {
		return nil
	}
	hash, _ := llms.HashFacadeToken(rawToken)
	if _, err := s.db.ExecContext(ctx, `DELETE FROM llm_facade_token WHERE token_hash = ?`, hash); err != nil {
		return fmt.Errorf("delete llm facade token: %w", err)
	}
	return nil
}

func (s *llmStore) GetLLMFacadeToken(ctx context.Context, rawToken string) (llms.FacadeToken, error) {
	hash, fingerprint := llms.HashFacadeToken(rawToken)
	row := s.db.QueryRowContext(ctx, `SELECT sandbox_id, token_hash, token_fingerprint, model, provider_id, wire_api, source, run_id, issued_at, expires_at, revoked_at FROM llm_facade_token WHERE token_hash = ?`, hash)
	token, err := llms.ScanFacadeToken(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return llms.FacadeToken{}, domain.ResourceError(domain.ErrNotFound, "llm facade token", fingerprint, fmt.Sprintf("llm facade token %s not found", fingerprint), err)
		}
		return llms.FacadeToken{}, err
	}
	return token, nil
}

// llmFacadeTokenRetention is how long a revoked facade token row is kept before
// it is physically pruned. The grace window keeps recently-revoked tokens around
// for debugging while bounding table growth from completed sessions.
const llmFacadeTokenRetention = time.Hour

const LLMFacadeTokenRetention = llmFacadeTokenRetention

func (s *llmStore) RevokeLLMFacadeTokensForSandbox(ctx context.Context, sandboxID string) error {
	now := time.Now().UTC()
	if _, err := s.db.ExecContext(ctx, `UPDATE llm_facade_token SET revoked_at = ? WHERE sandbox_id = ? AND revoked_at = 0`, now.Unix(), strings.TrimSpace(sandboxID)); err != nil {
		return fmt.Errorf("revoke llm facade tokens for sandbox: %w", err)
	}
	// Opportunistically prune long-dead rows (revoked beyond the retention grace,
	// or expired) so the table stays bounded across sessions. Both states already
	// fail closed at the handler, so deleting them changes nothing observable.
	cutoff := now.Add(-llmFacadeTokenRetention).Unix()
	if _, err := s.db.ExecContext(ctx, `DELETE FROM llm_facade_token WHERE (revoked_at != 0 AND revoked_at < ?) OR (expires_at != 0 AND expires_at < ?)`, cutoff, now.Unix()); err != nil {
		return fmt.Errorf("prune llm facade tokens: %w", err)
	}
	return nil
}
