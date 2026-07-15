package workflows

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
)

type NodeConfigValidator func(config map[string]any) error

// NodeDefinition is the versioned contract exposed to both the executor and
// clients which render node configuration forms.
type NodeDefinition struct {
	Type            NodeType            `json:"type"`
	Version         string              `json:"version"`
	Category        NodeCategory        `json:"category"`
	DisplayName     string              `json:"display_name"`
	Description     string              `json:"description,omitempty"`
	Trigger         bool                `json:"is_trigger"`
	SideEffect      bool                `json:"has_side_effects"`
	SupportsRetries bool                `json:"supports_retries"`
	RequiresSandbox bool                `json:"requires_sandbox"`
	ConfigSchema    json.RawMessage     `json:"config_schema"`
	InputSchema     json.RawMessage     `json:"input_schema"`
	OutputSchema    json.RawMessage     `json:"output_schema"`
	ValidateConfig  NodeConfigValidator `json:"-"`
}

type NodeCatalog struct {
	mu          sync.RWMutex
	definitions map[string]NodeDefinition
}

func NewNodeCatalog(definitions ...NodeDefinition) (*NodeCatalog, error) {
	catalog := &NodeCatalog{definitions: make(map[string]NodeDefinition, len(definitions))}
	for _, definition := range definitions {
		if err := catalog.Register(definition); err != nil {
			return nil, err
		}
	}
	return catalog, nil
}

// NewBuiltinNodeCatalog returns a mutable catalog initialized with all V1
// built-ins. A fresh value is returned so applications may register extensions
// without changing process-global state.
func NewBuiltinNodeCatalog() *NodeCatalog {
	catalog, err := NewNodeCatalog(builtinNodeDefinitions()...)
	if err != nil {
		panic(fmt.Sprintf("initialize workflow node catalog: %v", err))
	}
	return catalog
}

func (c *NodeCatalog) Register(definition NodeDefinition) error {
	if c == nil {
		return fmt.Errorf("node catalog is required")
	}
	definition = normalizeNodeDefinition(definition)
	if definition.Type == "" {
		return fmt.Errorf("node type is required")
	}
	if definition.Version == "" {
		return fmt.Errorf("node version is required")
	}
	if definition.Category == "" {
		return fmt.Errorf("node category is required")
	}
	for field, schema := range map[string]json.RawMessage{
		"config": definition.ConfigSchema,
		"input":  definition.InputSchema,
		"output": definition.OutputSchema,
	} {
		if !isJSONObject(schema) {
			return fmt.Errorf("%s %s %s schema must be a JSON object", definition.Type, definition.Version, field)
		}
	}
	key := catalogKey(definition.Type, definition.Version)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.definitions == nil {
		c.definitions = make(map[string]NodeDefinition)
	}
	if _, exists := c.definitions[key]; exists {
		return fmt.Errorf("node type %s version %s is already registered", definition.Type, definition.Version)
	}
	c.definitions[key] = cloneNodeDefinition(definition)
	return nil
}

func (c *NodeCatalog) Lookup(nodeType NodeType, version string) (NodeDefinition, bool) {
	if c == nil {
		return NodeDefinition{}, false
	}
	nodeType = normalizeNodeType(nodeType)
	version = normalizeNodeVersion(version)
	c.mu.RLock()
	definition, ok := c.definitions[catalogKey(nodeType, version)]
	c.mu.RUnlock()
	if !ok {
		return NodeDefinition{}, false
	}
	return cloneNodeDefinition(definition), true
}

func (c *NodeCatalog) List() []NodeDefinition {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	definitions := make([]NodeDefinition, 0, len(c.definitions))
	for _, definition := range c.definitions {
		definitions = append(definitions, cloneNodeDefinition(definition))
	}
	c.mu.RUnlock()
	sort.Slice(definitions, func(i, j int) bool {
		if definitions[i].Category != definitions[j].Category {
			return definitions[i].Category < definitions[j].Category
		}
		if definitions[i].Type != definitions[j].Type {
			return definitions[i].Type < definitions[j].Type
		}
		return definitions[i].Version < definitions[j].Version
	})
	return definitions
}

func (c *NodeCatalog) IsTrigger(nodeType NodeType, version string) bool {
	definition, ok := c.Lookup(nodeType, version)
	return ok && definition.Trigger
}

func normalizeNodeDefinition(definition NodeDefinition) NodeDefinition {
	definition.Type = normalizeNodeType(definition.Type)
	definition.Version = normalizeNodeVersion(definition.Version)
	definition.Category = NodeCategory(strings.ToLower(strings.TrimSpace(string(definition.Category))))
	definition.DisplayName = strings.TrimSpace(definition.DisplayName)
	definition.Description = strings.TrimSpace(definition.Description)
	definition.ConfigSchema = cloneJSON(definition.ConfigSchema)
	definition.InputSchema = cloneJSON(definition.InputSchema)
	definition.OutputSchema = cloneJSON(definition.OutputSchema)
	return definition
}

func cloneNodeDefinition(definition NodeDefinition) NodeDefinition {
	definition.ConfigSchema = cloneJSON(definition.ConfigSchema)
	definition.InputSchema = cloneJSON(definition.InputSchema)
	definition.OutputSchema = cloneJSON(definition.OutputSchema)
	return definition
}

func cloneJSON(value json.RawMessage) json.RawMessage {
	if value == nil {
		return nil
	}
	return append(json.RawMessage(nil), value...)
}

func catalogKey(nodeType NodeType, version string) string {
	return string(nodeType) + "@" + version
}

func normalizeNodeType(nodeType NodeType) NodeType {
	return NodeType(strings.ToLower(strings.TrimSpace(string(nodeType))))
}

func normalizeNodeVersion(version string) string {
	version = strings.ToLower(strings.TrimSpace(version))
	if version == "" {
		return DefaultNodeVersion
	}
	return version
}

func builtinNodeDefinitions() []NodeDefinition {
	objectInput := jsonSchema(nil, nil, true)
	objectOutput := jsonSchema(nil, nil, true)
	definition := func(nodeType NodeType, category NodeCategory, displayName string, trigger, sideEffect bool, properties map[string]any, required []string, validator NodeConfigValidator) NodeDefinition {
		requiresSandbox := nodeType == NodeTypeCommand || nodeType == NodeTypeShell || nodeType == NodeTypeAgent
		return NodeDefinition{
			Type:            nodeType,
			Version:         DefaultNodeVersion,
			Category:        category,
			DisplayName:     displayName,
			Trigger:         trigger,
			SideEffect:      sideEffect,
			SupportsRetries: !trigger,
			RequiresSandbox: requiresSandbox,
			ConfigSchema:    jsonSchema(properties, required, false),
			InputSchema:     objectInput,
			OutputSchema:    objectOutput,
			ValidateConfig:  validator,
		}
	}
	stringProperty := func(description string) map[string]any {
		return map[string]any{"type": "string", "description": description}
	}
	numberProperty := func(description string) map[string]any {
		return map[string]any{"type": "integer", "description": description}
	}

	return []NodeDefinition{
		definition(NodeTypeManual, NodeCategoryTrigger, "Manual", true, false, nil, nil, nil),
		definition(NodeTypeCron, NodeCategoryTrigger, "Cron", true, false, map[string]any{
			"expression": stringProperty("Five-field cron expression"),
			"timezone":   stringProperty("IANA timezone name"),
		}, []string{"expression"}, requireStrings("expression")),
		definition(NodeTypeInterval, NodeCategoryTrigger, "Interval", true, false, map[string]any{
			"interval_ms": numberProperty("Interval in milliseconds"),
		}, []string{"interval_ms"}, positiveNumber("interval_ms")),
		definition(NodeTypeWebhook, NodeCategoryTrigger, "Webhook", true, false, map[string]any{
			"path":   stringProperty("Optional stable webhook path"),
			"secret": stringProperty("Optional verification secret reference"),
		}, nil, nil),
		definition(NodeTypeEvent, NodeCategoryTrigger, "Event", true, false, map[string]any{
			"topic": stringProperty("Event topic or topic pattern"),
		}, []string{"topic"}, requireStrings("topic")),
		definition(NodeTypeCommand, NodeCategoryUtility, "Command", false, true, map[string]any{
			"command": stringProperty("Executable or command line"),
			"args":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			"cwd":     stringProperty("Working directory"),
			"env":     map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
		}, []string{"command"}, requireStrings("command")),
		definition(NodeTypeShell, NodeCategoryUtility, "Shell", false, true, map[string]any{
			"script": stringProperty("Shell script"),
			"cwd":    stringProperty("Working directory"),
		}, []string{"script"}, requireStrings("script")),
		definition(NodeTypeAgent, NodeCategoryAgent, "Agent", false, true, map[string]any{
			"agent_definition_id": stringProperty("Referenced agent definition ID"),
			"prompt":              stringProperty("Optional static prompt"),
			"output_schema":       map[string]any{"type": "object"},
		}, []string{"agent_definition_id"}, requireStrings("agent_definition_id")),
		definition(NodeTypeLLM, NodeCategoryAgent, "LLM", false, false, map[string]any{
			"model":         stringProperty("Optional model override"),
			"prompt":        stringProperty("Optional static prompt"),
			"output_schema": map[string]any{"type": "object"},
		}, nil, nil),
		definition(NodeTypeHTTP, NodeCategoryIntegration, "HTTP", false, true, map[string]any{
			"method":  stringProperty("HTTP method"),
			"url":     stringProperty("HTTP or HTTPS URL"),
			"headers": map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
			"body":    map[string]any{},
		}, []string{"url"}, validateHTTPConfig),
		definition(NodeTypeCapability, NodeCategoryIntegration, "Capability", false, true, map[string]any{
			"capability_id": stringProperty("Referenced capability ID"),
			"operation":     stringProperty("Capability operation"),
		}, []string{"capability_id", "operation"}, requireStrings("capability_id", "operation")),
		definition(NodeTypeAction, NodeCategoryIntegration, "Action", false, true, map[string]any{
			"provider": stringProperty("Action provider ID"),
			"action":   stringProperty("Provider action name"),
		}, []string{"provider", "action"}, requireStrings("provider", "action")),
		definition(NodeTypeCondition, NodeCategoryFlow, "Condition", false, false, map[string]any{
			"expression": stringProperty("CEL boolean expression"),
		}, []string{"expression"}, requireStrings("expression")),
		definition(NodeTypeJSONTransform, NodeCategoryTransform, "JSON Transform", false, false, map[string]any{
			"expression": stringProperty("CEL value expression"),
		}, []string{"expression"}, requireStrings("expression")),
		definition(NodeTypeLog, NodeCategoryUtility, "Log", false, false, map[string]any{
			"level":   stringProperty("Log level"),
			"message": stringProperty("Optional static message"),
		}, nil, nil),
		definition(NodeTypePublishEvent, NodeCategoryIntegration, "Publish Event", false, true, map[string]any{
			"topic":   stringProperty("Published event topic"),
			"payload": map[string]any{},
		}, []string{"topic"}, requireStrings("topic")),
	}
}

func jsonSchema(properties map[string]any, required []string, additionalProperties bool) json.RawMessage {
	schema := map[string]any{
		"$schema":              "https://json-schema.org/draft/2020-12/schema",
		"type":                 "object",
		"additionalProperties": additionalProperties,
	}
	if len(properties) > 0 {
		schema["properties"] = properties
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	encoded, err := json.Marshal(schema)
	if err != nil {
		panic(fmt.Sprintf("encode built-in node schema: %v", err))
	}
	return encoded
}

func isJSONObject(raw json.RawMessage) bool {
	var value map[string]any
	return len(raw) > 0 && json.Unmarshal(raw, &value) == nil && value != nil
}

func requireStrings(keys ...string) NodeConfigValidator {
	return func(config map[string]any) error {
		for _, key := range keys {
			value, ok := config[key].(string)
			if !ok || strings.TrimSpace(value) == "" {
				return fmt.Errorf("config.%s is required and must be a non-empty string", key)
			}
		}
		return nil
	}
}

func positiveNumber(key string) NodeConfigValidator {
	return func(config map[string]any) error {
		value, ok := config[key].(json.Number)
		if !ok {
			return fmt.Errorf("config.%s is required and must be a positive integer", key)
		}
		parsed, err := value.Int64()
		if err != nil || parsed <= 0 {
			return fmt.Errorf("config.%s is required and must be a positive integer", key)
		}
		return nil
	}
}

func validateHTTPConfig(config map[string]any) error {
	if err := requireStrings("url")(config); err != nil {
		return err
	}
	rawURL := strings.TrimSpace(config["url"].(string))
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return fmt.Errorf("config.url must be an absolute HTTP or HTTPS URL")
	}
	return nil
}
