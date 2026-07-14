package llms

import (
	"net/http"
	"time"
)

const (
	ProviderFamilyOpenAI    = "openai"
	ProviderFamilyAnthropic = "anthropic"

	ProviderScopeSystem     = "system"
	ProviderScopeEnvDefault = "env_default"
	ProviderScopeSessionEnv = "session_env"

	ProviderIDDefaultOpenAI    = "default"
	ProviderIDDefaultAnthropic = "anthropic"

	APIProtocolResponses       = "responses"
	APIProtocolChatCompletions = "chat_completions"
	APIProtocolMessages        = "messages"
)

type Provider struct {
	ID                           string
	Name                         string
	ProviderType                 string
	DefaultWireAPI               string
	BaseURL                      string
	APIKey                       string
	AuthHeader                   string
	AuthScheme                   string
	HeadersJSON                  string
	UseGenericResponsesTextParts bool
	Weight                       int
	Enabled                      bool
	Scope                        string
	CreatedAt                    time.Time
	UpdatedAt                    time.Time
}

type Model struct {
	ID           string
	Name         string
	Description  string
	DefaultModel bool
	Enabled      bool
	Scope        string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// ProviderModelConfig is the provider-specific projection of a model. Model
// metadata is stored once in llm_model while WireAPI and Weight belong to the
// provider/model association.
type ProviderModelConfig struct {
	Model   Model
	WireAPI string
	Weight  int
}

// ProviderConfig is the management projection of an LLM provider and all of
// its associated models. APIKey is deliberately omitted from list/get
// responses by the config store; APIKeySet lets callers render the credential
// state without exposing the stored secret.
type ProviderConfig struct {
	Provider               Provider
	Models                 []ProviderModelConfig
	APIKeySet              bool
	ActiveFacadeTokenCount int
}

type ResolvedTarget struct {
	Provider Provider
	Model    Model
	WireAPI  string
	Endpoint string
	Headers  http.Header
}

type FacadeToken struct {
	SandboxID        string
	TokenHash        string
	TokenFingerprint string
	Model            string
	ProviderID       string
	WireAPI          string
	Source           string
	RunID            string
	IssuedAt         time.Time
	ExpiresAt        time.Time
	RevokedAt        time.Time
}
