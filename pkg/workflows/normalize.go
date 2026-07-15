package workflows

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
)

// NormalizeWorkflowSpec applies execution defaults and produces deterministic
// node/edge ordering. It deliberately preserves invalid values so validation
// can report them rather than silently repairing operator mistakes.
func NormalizeWorkflowSpec(spec WorkflowSpec) WorkflowSpec {
	normalized := WorkflowSpec{
		Name:        strings.TrimSpace(spec.Name),
		Description: strings.TrimSpace(spec.Description),
		Nodes:       make([]NodeSpec, len(spec.Nodes)),
		Edges:       make([]EdgeSpec, len(spec.Edges)),
		Triggers:    make([]WorkflowTriggerSpec, len(spec.Triggers)),
		Settings:    normalizeWorkflowSettings(spec.Settings),
		Labels:      normalizeLabels(spec.Labels),
	}
	for index, node := range spec.Nodes {
		node.ID = strings.TrimSpace(node.ID)
		node.Name = strings.TrimSpace(node.Name)
		if node.Name == "" {
			node.Name = node.ID
		}
		node.Type = normalizeNodeType(node.Type)
		node.Version = normalizeNodeVersion(node.Version)
		node.SandboxGroup = strings.TrimSpace(node.SandboxGroup)
		node.InputExpression = strings.TrimSpace(node.InputExpression)
		if node.TimeoutMs == 0 {
			node.TimeoutMs = normalized.Settings.DefaultNodeTimeoutMs
		}
		node.Retry = normalizeRetryPolicy(node.Retry)
		node.FailurePolicy = NodeFailurePolicy(strings.ToLower(strings.TrimSpace(string(node.FailurePolicy))))
		if node.FailurePolicy == "" {
			node.FailurePolicy = NodeFailurePolicyFailWorkflow
		}
		node.Config = normalizeRawJSON(node.Config, json.RawMessage(`{}`))
		node.InputBindings = normalizeInputBindings(node.InputBindings)
		node.Labels = normalizeLabels(node.Labels)
		normalized.Nodes[index] = node
	}
	for index, edge := range spec.Edges {
		edge.ID = strings.TrimSpace(edge.ID)
		edge.SourceNodeID = strings.TrimSpace(edge.SourceNodeID)
		edge.SourcePort = strings.TrimSpace(edge.SourcePort)
		if edge.SourcePort == "" {
			edge.SourcePort = "output"
		}
		edge.TargetNodeID = strings.TrimSpace(edge.TargetNodeID)
		edge.TargetPort = strings.TrimSpace(edge.TargetPort)
		if edge.TargetPort == "" {
			edge.TargetPort = "input"
		}
		edge.Condition = strings.TrimSpace(edge.Condition)
		if edge.ID == "" {
			if edgeID, err := StableWorkflowEdgeID(edge.SourceNodeID, edge.SourcePort, edge.TargetNodeID, edge.TargetPort); err == nil {
				edge.ID = edgeID
			}
		}
		normalized.Edges[index] = edge
	}
	for index, trigger := range spec.Triggers {
		trigger.ID = strings.TrimSpace(trigger.ID)
		trigger.NodeID = strings.TrimSpace(trigger.NodeID)
		trigger.Name = strings.TrimSpace(trigger.Name)
		trigger.Kind = normalizeTriggerKind(trigger.Kind)
		trigger.Config = normalizeRawJSON(trigger.Config, json.RawMessage(`{}`))
		if trigger.ID == "" {
			if triggerID, err := StableWorkflowTriggerSpecID(trigger.NodeID, trigger.Kind); err == nil {
				trigger.ID = triggerID
			}
		}
		if trigger.Name == "" {
			trigger.Name = trigger.NodeID
		}
		normalized.Triggers[index] = trigger
	}
	sort.SliceStable(normalized.Nodes, func(i, j int) bool {
		if normalized.Nodes[i].ID != normalized.Nodes[j].ID {
			return normalized.Nodes[i].ID < normalized.Nodes[j].ID
		}
		if normalized.Nodes[i].Type != normalized.Nodes[j].Type {
			return normalized.Nodes[i].Type < normalized.Nodes[j].Type
		}
		return normalized.Nodes[i].Version < normalized.Nodes[j].Version
	})
	sort.SliceStable(normalized.Edges, func(i, j int) bool {
		if normalized.Edges[i].ID != normalized.Edges[j].ID {
			return normalized.Edges[i].ID < normalized.Edges[j].ID
		}
		if normalized.Edges[i].SourceNodeID != normalized.Edges[j].SourceNodeID {
			return normalized.Edges[i].SourceNodeID < normalized.Edges[j].SourceNodeID
		}
		if normalized.Edges[i].TargetNodeID != normalized.Edges[j].TargetNodeID {
			return normalized.Edges[i].TargetNodeID < normalized.Edges[j].TargetNodeID
		}
		if normalized.Edges[i].SourcePort != normalized.Edges[j].SourcePort {
			return normalized.Edges[i].SourcePort < normalized.Edges[j].SourcePort
		}
		return normalized.Edges[i].TargetPort < normalized.Edges[j].TargetPort
	})
	sort.SliceStable(normalized.Triggers, func(i, j int) bool {
		if normalized.Triggers[i].ID != normalized.Triggers[j].ID {
			return normalized.Triggers[i].ID < normalized.Triggers[j].ID
		}
		if normalized.Triggers[i].NodeID != normalized.Triggers[j].NodeID {
			return normalized.Triggers[i].NodeID < normalized.Triggers[j].NodeID
		}
		return normalized.Triggers[i].Kind < normalized.Triggers[j].Kind
	})
	return normalized
}

func normalizeWorkflowSettings(settings WorkflowSettings) WorkflowSettings {
	settings.ConcurrencyPolicy = WorkflowConcurrencyPolicy(strings.ToLower(strings.TrimSpace(string(settings.ConcurrencyPolicy))))
	if settings.ConcurrencyPolicy == "" {
		settings.ConcurrencyPolicy = WorkflowConcurrencySerial
	}
	if settings.MaxParallelNodes == 0 {
		settings.MaxParallelNodes = DefaultMaxParallelNodes
	}
	if settings.DefaultNodeTimeoutMs == 0 {
		settings.DefaultNodeTimeoutMs = DefaultNodeTimeoutMs
	}
	if settings.MaxEventChainDepth == 0 {
		settings.MaxEventChainDepth = DefaultMaxEventChainDepth
	}
	return settings
}

func normalizeLabels(labels map[string]string) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	normalized := make(map[string]string, len(labels))
	for key, value := range labels {
		normalized[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return normalized
}

func normalizeTriggerKind(kind TriggerKind) TriggerKind {
	return TriggerKind(strings.ToLower(strings.TrimSpace(string(kind))))
}

func NodeTypeForTriggerKind(kind TriggerKind) (NodeType, bool) {
	switch normalizeTriggerKind(kind) {
	case TriggerKindManual:
		return NodeTypeManual, true
	case TriggerKindCron:
		return NodeTypeCron, true
	case TriggerKindInterval:
		return NodeTypeInterval, true
	case TriggerKindWebhook:
		return NodeTypeWebhook, true
	case TriggerKindEvent:
		return NodeTypeEvent, true
	default:
		return "", false
	}
}

func TriggerKindForNodeType(nodeType NodeType) (TriggerKind, bool) {
	switch normalizeNodeType(nodeType) {
	case NodeTypeManual:
		return TriggerKindManual, true
	case NodeTypeCron:
		return TriggerKindCron, true
	case NodeTypeInterval:
		return TriggerKindInterval, true
	case NodeTypeWebhook:
		return TriggerKindWebhook, true
	case NodeTypeEvent:
		return TriggerKindEvent, true
	default:
		return "", false
	}
}

func normalizeRetryPolicy(policy RetryPolicy) RetryPolicy {
	if policy.MaxAttempts == 0 {
		policy.MaxAttempts = 1
	}
	if policy.InitialBackoffMs == 0 {
		policy.InitialBackoffMs = DefaultRetryBackoffMs
	}
	if policy.MaxBackoffMs == 0 {
		policy.MaxBackoffMs = DefaultRetryMaxBackoffMs
	}
	if policy.Multiplier == 0 {
		policy.Multiplier = DefaultRetryMultiplier
	}
	return policy
}

func normalizeInputBindings(bindings map[string]string) map[string]string {
	if len(bindings) == 0 {
		return nil
	}
	normalized := make(map[string]string, len(bindings))
	for name, expression := range bindings {
		normalized[strings.TrimSpace(name)] = strings.TrimSpace(expression)
	}
	return normalized
}

func normalizeRawJSON(raw json.RawMessage, fallback json.RawMessage) json.RawMessage {
	raw = json.RawMessage(bytes.TrimSpace(raw))
	if len(raw) == 0 {
		return cloneJSON(fallback)
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return cloneJSON(raw)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return cloneJSON(raw)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return cloneJSON(raw)
	}
	return canonical
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON documents")
		}
		return err
	}
	return nil
}

func DecodeNodeConfig(node NodeSpec) (map[string]any, error) {
	var config map[string]any
	decoder := json.NewDecoder(bytes.NewReader(node.Config))
	decoder.UseNumber()
	if err := decoder.Decode(&config); err != nil {
		return nil, fmt.Errorf("decode node %s config: %w", node.ID, err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return nil, fmt.Errorf("decode node %s config: %w", node.ID, err)
	}
	if config == nil {
		return nil, fmt.Errorf("node %s config must be a JSON object", node.ID)
	}
	return config, nil
}

func DecodeTriggerConfig(trigger WorkflowTriggerSpec) (map[string]any, error) {
	var config map[string]any
	decoder := json.NewDecoder(bytes.NewReader(trigger.Config))
	decoder.UseNumber()
	if err := decoder.Decode(&config); err != nil {
		return nil, fmt.Errorf("decode trigger %s config: %w", trigger.ID, err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return nil, fmt.Errorf("decode trigger %s config: %w", trigger.ID, err)
	}
	if config == nil {
		return nil, fmt.Errorf("trigger %s config must be a JSON object", trigger.ID)
	}
	return config, nil
}

func EncodeWorkflowSpec(spec WorkflowSpec) (string, error) {
	normalized := NormalizeWorkflowSpec(spec)
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return "", fmt.Errorf("encode workflow spec: %w", err)
	}
	return string(encoded), nil
}

func DecodeWorkflowSpec(specJSON string) (WorkflowSpec, error) {
	var spec WorkflowSpec
	decoder := json.NewDecoder(strings.NewReader(strings.TrimSpace(specJSON)))
	decoder.UseNumber()
	if err := decoder.Decode(&spec); err != nil {
		return WorkflowSpec{}, fmt.Errorf("decode workflow spec: %w", err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return WorkflowSpec{}, fmt.Errorf("decode workflow spec: %w", err)
	}
	return NormalizeWorkflowSpec(spec), nil
}

func WorkflowSpecHash(spec WorkflowSpec) (string, error) {
	encoded, err := EncodeWorkflowSpec(spec)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(encoded))
	return hex.EncodeToString(digest[:]), nil
}
