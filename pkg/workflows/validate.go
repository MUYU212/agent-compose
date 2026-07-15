package workflows

import (
	"fmt"
	"sort"
	"strings"
)

type ValidationSeverity string

const (
	ValidationSeverityError   ValidationSeverity = "error"
	ValidationSeverityWarning ValidationSeverity = "warning"
)

type ValidationIssue struct {
	Path      string             `json:"path"`
	Code      string             `json:"code"`
	Message   string             `json:"message"`
	Severity  ValidationSeverity `json:"severity"`
	NodeID    string             `json:"node_id,omitempty"`
	EdgeID    string             `json:"edge_id,omitempty"`
	TriggerID string             `json:"trigger_id,omitempty"`
}

type ValidationResult struct {
	Valid            bool              `json:"valid"`
	Issues           []ValidationIssue `json:"issues,omitempty"`
	SpecHash         string            `json:"spec_hash,omitempty"`
	TopologicalOrder []string          `json:"topological_order,omitempty"`
	TriggerNodeIDs   []string          `json:"trigger_node_ids,omitempty"`
	NormalizedSpec   WorkflowSpec      `json:"normalized_spec"`
}

type PreparedWorkflowSpec struct {
	Spec             WorkflowSpec
	SpecHash         string
	TopologicalOrder []string
	TriggerNodeIDs   []string
}

type ValidationError struct {
	Issues []ValidationIssue
}

func (e *ValidationError) Error() string {
	if e == nil || len(e.Issues) == 0 {
		return "workflow spec is invalid"
	}
	parts := make([]string, 0, len(e.Issues))
	for _, issue := range e.Issues {
		if issue.Severity != ValidationSeverityError {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s: %s", issue.Path, issue.Message))
		if len(parts) == 3 {
			break
		}
	}
	if len(parts) == 0 {
		return "workflow spec is invalid"
	}
	return "workflow spec is invalid: " + strings.Join(parts, "; ")
}

// ValidateWorkflowSpec normalizes and validates a graph. Supplying no catalog
// uses the built-ins; a custom catalog may be supplied for registered node
// extensions.
func ValidateWorkflowSpec(spec WorkflowSpec, catalogs ...*NodeCatalog) ValidationResult {
	catalog := NewBuiltinNodeCatalog()
	if len(catalogs) > 0 && catalogs[0] != nil {
		catalog = catalogs[0]
	}
	normalized := NormalizeWorkflowSpec(spec)
	validator := workflowSpecValidator{
		spec:         normalized,
		catalog:      catalog,
		nodes:        make(map[string]NodeSpec, len(normalized.Nodes)),
		nodePaths:    make(map[string]string, len(normalized.Nodes)),
		definitions:  make(map[string]NodeDefinition, len(normalized.Nodes)),
		triggerNodes: make(map[string]string, len(normalized.Triggers)),
		incoming:     make(map[string]int, len(normalized.Nodes)),
		adjacency:    make(map[string][]string, len(normalized.Nodes)),
	}
	validator.validate()
	sortValidationIssues(validator.issues)
	result := ValidationResult{
		Valid:            !hasValidationErrors(validator.issues),
		Issues:           validator.issues,
		TopologicalOrder: validator.topologicalOrder,
		TriggerNodeIDs:   validator.triggerNodeIDs,
		NormalizedSpec:   normalized,
	}
	if hash, err := WorkflowSpecHash(normalized); err == nil {
		result.SpecHash = hash
	} else {
		result.Issues = append(result.Issues, ValidationIssue{
			Path:     "spec",
			Code:     "encode_failed",
			Message:  err.Error(),
			Severity: ValidationSeverityError,
		})
		result.Valid = false
		sortValidationIssues(result.Issues)
	}
	return result
}

func PrepareWorkflowSpec(spec WorkflowSpec, catalogs ...*NodeCatalog) (PreparedWorkflowSpec, error) {
	result := ValidateWorkflowSpec(spec, catalogs...)
	if !result.Valid {
		return PreparedWorkflowSpec{}, &ValidationError{Issues: result.Issues}
	}
	return PreparedWorkflowSpec{
		Spec:             result.NormalizedSpec,
		SpecHash:         result.SpecHash,
		TopologicalOrder: append([]string(nil), result.TopologicalOrder...),
		TriggerNodeIDs:   append([]string(nil), result.TriggerNodeIDs...),
	}, nil
}

type expressionReference struct {
	path         string
	consumerNode string
	edgeSource   string
	references   []string
}

type workflowSpecValidator struct {
	spec             WorkflowSpec
	catalog          *NodeCatalog
	nodes            map[string]NodeSpec
	nodePaths        map[string]string
	definitions      map[string]NodeDefinition
	triggerNodes     map[string]string
	incoming         map[string]int
	adjacency        map[string][]string
	issues           []ValidationIssue
	topologicalOrder []string
	triggerNodeIDs   []string
	references       []expressionReference
	expressionEnv    *ExpressionEnvironment
}

func (v *workflowSpecValidator) validate() {
	if v.spec.Name == "" {
		v.error("name", "required", "workflow name is required")
	}
	v.validateLabels("labels", v.spec.Labels)
	v.validateSettings()
	expressionEnv, err := NewExpressionEnvironment()
	if err != nil {
		v.error("spec", "cel_environment", err.Error())
	} else {
		v.expressionEnv = expressionEnv
	}
	v.indexNodes()
	v.validateNodes()
	v.validateTriggers()
	v.validateEdges()
	v.validateTriggerRoots()
	v.validateAcyclic()
	v.validateReachability()
	v.validateExpressionReferences()
	sort.Strings(v.triggerNodeIDs)
}

func (v *workflowSpecValidator) validateSettings() {
	settings := v.spec.Settings
	switch settings.ConcurrencyPolicy {
	case WorkflowConcurrencySerial, WorkflowConcurrencyParallel:
	default:
		v.error("settings.concurrency_policy", "unsupported_concurrency_policy", fmt.Sprintf("unsupported concurrency policy %q", settings.ConcurrencyPolicy))
	}
	if settings.MaxParallelNodes <= 0 || settings.MaxParallelNodes > 256 {
		v.error("settings.max_parallel_nodes", "invalid_parallelism", "max_parallel_nodes must be between 1 and 256")
	}
	if settings.DefaultNodeTimeoutMs <= 0 {
		v.error("settings.default_node_timeout_ms", "invalid_timeout", "default_node_timeout_ms must be positive")
	}
	if settings.MaxEventChainDepth <= 0 || settings.MaxEventChainDepth > 128 {
		v.error("settings.max_event_chain_depth", "invalid_chain_depth", "max_event_chain_depth must be between 1 and 128")
	}
}

func (v *workflowSpecValidator) validateLabels(path string, labels map[string]string) {
	for key := range labels {
		if strings.TrimSpace(key) == "" {
			v.error(path, "invalid_label", "label keys must be non-empty")
		}
	}
}

func (v *workflowSpecValidator) indexNodes() {
	if len(v.spec.Nodes) == 0 {
		v.error("nodes", "required", "at least one node is required")
		return
	}
	for index, node := range v.spec.Nodes {
		path := fmt.Sprintf("nodes[%d]", index)
		if node.ID == "" {
			v.error(path+".id", "required", "node id is required")
			continue
		}
		if previousPath, exists := v.nodePaths[node.ID]; exists {
			v.error(path+".id", "duplicate_node_id", fmt.Sprintf("node id %q duplicates %s", node.ID, previousPath))
			continue
		}
		v.nodes[node.ID] = node
		v.nodePaths[node.ID] = path
		v.incoming[node.ID] = 0
		v.adjacency[node.ID] = nil
	}
}

func (v *workflowSpecValidator) validateNodes() {
	for index, node := range v.spec.Nodes {
		path := fmt.Sprintf("nodes[%d]", index)
		if node.Type == "" {
			v.error(path+".type", "required", "node type is required")
			continue
		}
		definition, ok := v.catalog.Lookup(node.Type, node.Version)
		if !ok {
			v.error(path+".version", "unknown_node_version", fmt.Sprintf("node type %q version %q is not registered", node.Type, node.Version))
		} else if node.ID != "" {
			v.definitions[node.ID] = definition
		}
		if node.TimeoutMs <= 0 {
			v.error(path+".timeout_ms", "invalid_timeout", "timeout_ms must be positive")
		}
		v.validateRetry(path+".retry", node, definition, ok)
		switch node.FailurePolicy {
		case NodeFailurePolicyFailWorkflow, NodeFailurePolicyContinue:
		default:
			v.error(path+".failure_policy", "unsupported_failure_policy", fmt.Sprintf("unsupported failure policy %q", node.FailurePolicy))
		}
		config, err := DecodeNodeConfig(node)
		if err != nil {
			v.error(path+".config", "invalid_config", err.Error())
		} else {
			if ok && !definition.Trigger && definition.ValidateConfig != nil {
				if err := definition.ValidateConfig(config); err != nil {
					v.error(path+".config", "invalid_config", err.Error())
				}
			}
			v.validateConfigExpression(path, node, config)
		}
		v.validateLabels(path+".labels", node.Labels)
		if node.InputExpression != "" && len(node.InputBindings) > 0 {
			v.error(path+".input_expression", "ambiguous_input", "input_expression and input_bindings cannot both be set")
		}
		if node.InputExpression != "" {
			v.compileExpression(path+".input_expression", node.InputExpression, false, node.ID, "")
		}
		bindingNames := make([]string, 0, len(node.InputBindings))
		for name := range node.InputBindings {
			bindingNames = append(bindingNames, name)
		}
		sort.Strings(bindingNames)
		for _, name := range bindingNames {
			bindingPath := path + ".input_bindings"
			if name == "" {
				v.error(bindingPath, "invalid_binding_name", "input binding name is required")
				continue
			}
			v.compileExpression(bindingPath+"["+name+"]", node.InputBindings[name], false, node.ID, "")
		}
	}
}

func (v *workflowSpecValidator) validateTriggers() {
	if len(v.spec.Triggers) == 0 {
		v.error("triggers", "trigger_required", "at least one trigger is required")
	}
	triggerIDs := make(map[string]string, len(v.spec.Triggers))
	for index, trigger := range v.spec.Triggers {
		path := fmt.Sprintf("triggers[%d]", index)
		if trigger.ID == "" {
			v.error(path+".trigger_id", "required", "trigger id is required")
		} else if previousPath, exists := triggerIDs[trigger.ID]; exists {
			v.error(path+".trigger_id", "duplicate_trigger_id", fmt.Sprintf("trigger id %q duplicates %s", trigger.ID, previousPath))
		} else {
			triggerIDs[trigger.ID] = path
		}
		if trigger.NodeID == "" {
			v.error(path+".node_id", "required", "trigger node id is required")
			continue
		}
		if previousTriggerID, exists := v.triggerNodes[trigger.NodeID]; exists {
			v.error(path+".node_id", "duplicate_trigger_node", fmt.Sprintf("node %q is already configured by trigger %q", trigger.NodeID, previousTriggerID))
			continue
		}
		v.triggerNodes[trigger.NodeID] = trigger.ID
		node, exists := v.nodes[trigger.NodeID]
		if !exists {
			v.error(path+".node_id", "unknown_node", fmt.Sprintf("trigger node %q does not exist", trigger.NodeID))
			continue
		}
		expectedNodeType, validKind := NodeTypeForTriggerKind(trigger.Kind)
		if !validKind {
			v.error(path+".kind", "unknown_trigger_kind", fmt.Sprintf("unsupported trigger kind %q", trigger.Kind))
		} else if node.Type != expectedNodeType {
			v.error(path+".kind", "trigger_kind_mismatch", fmt.Sprintf("trigger kind %q requires node type %q, got %q", trigger.Kind, expectedNodeType, node.Type))
		}
		definition, known := v.definitions[trigger.NodeID]
		if known && !definition.Trigger {
			v.error(path+".node_id", "not_trigger_node", fmt.Sprintf("node %q is not a trigger node", trigger.NodeID))
		}
		config, err := DecodeTriggerConfig(trigger)
		if err != nil {
			v.error(path+".config", "invalid_config", err.Error())
		} else if known && definition.Trigger && definition.ValidateConfig != nil {
			if err := definition.ValidateConfig(config); err != nil {
				v.error(path+".config", "invalid_config", err.Error())
			}
		}
		v.triggerNodeIDs = append(v.triggerNodeIDs, trigger.NodeID)
	}
	for nodeID, definition := range v.definitions {
		if !definition.Trigger {
			continue
		}
		if _, configured := v.triggerNodes[nodeID]; !configured {
			v.error(v.nodePaths[nodeID], "trigger_spec_required", fmt.Sprintf("trigger node %q requires a trigger specification", nodeID))
		}
	}
}

func (v *workflowSpecValidator) validateRetry(path string, node NodeSpec, definition NodeDefinition, known bool) {
	retry := node.Retry
	if retry.MaxAttempts <= 0 || retry.MaxAttempts > 100 {
		v.error(path+".max_attempts", "invalid_max_attempts", "max_attempts must be between 1 and 100")
	}
	if retry.InitialBackoffMs < 0 {
		v.error(path+".initial_backoff_ms", "invalid_backoff", "initial_backoff_ms cannot be negative")
	}
	if retry.MaxBackoffMs < retry.InitialBackoffMs {
		v.error(path+".max_backoff_ms", "invalid_backoff", "max_backoff_ms must be greater than or equal to initial_backoff_ms")
	}
	if retry.Multiplier < 1 {
		v.error(path+".multiplier", "invalid_backoff_multiplier", "retry multiplier must be at least 1")
	}
	if known && definition.SideEffect && retry.MaxAttempts > 1 {
		v.warning(path+".max_attempts", "side_effect_retry", fmt.Sprintf("%s nodes may only be retried safely when the downstream operation honors the execution idempotency key", node.Type))
	}
}

func (v *workflowSpecValidator) validateConfigExpression(path string, node NodeSpec, config map[string]any) {
	var requireBoolean bool
	switch node.Type {
	case NodeTypeCondition:
		requireBoolean = true
	case NodeTypeJSONTransform:
	default:
		return
	}
	expression, _ := config["expression"].(string)
	v.compileExpression(path+".config.expression", expression, requireBoolean, node.ID, "")
}

func (v *workflowSpecValidator) validateEdges() {
	edgeIDs := make(map[string]string, len(v.spec.Edges))
	edgeConnections := make(map[string]string, len(v.spec.Edges))
	for index, edge := range v.spec.Edges {
		path := fmt.Sprintf("edges[%d]", index)
		if edge.ID == "" {
			v.error(path+".id", "required", "edge id is required")
		} else if previousPath, exists := edgeIDs[edge.ID]; exists {
			v.error(path+".id", "duplicate_edge_id", fmt.Sprintf("edge id %q duplicates %s", edge.ID, previousPath))
		} else {
			edgeIDs[edge.ID] = path
		}
		connection := strings.Join([]string{edge.SourceNodeID, edge.SourcePort, edge.TargetNodeID, edge.TargetPort}, "\x00")
		if previousPath, exists := edgeConnections[connection]; exists {
			v.error(path, "duplicate_edge", fmt.Sprintf("edge duplicates the connection declared at %s", previousPath))
		} else {
			edgeConnections[connection] = path
		}
		_, sourceExists := v.nodes[edge.SourceNodeID]
		_, targetExists := v.nodes[edge.TargetNodeID]
		if edge.SourceNodeID == "" {
			v.error(path+".source_node_id", "required", "source_node_id is required")
		} else if !sourceExists {
			v.error(path+".source_node_id", "unknown_node", fmt.Sprintf("source node %q does not exist", edge.SourceNodeID))
		}
		if edge.TargetNodeID == "" {
			v.error(path+".target_node_id", "required", "target_node_id is required")
		} else if !targetExists {
			v.error(path+".target_node_id", "unknown_node", fmt.Sprintf("target node %q does not exist", edge.TargetNodeID))
		}
		if edge.SourcePort == "" {
			v.error(path+".source_port", "required", "source_port is required")
		}
		if edge.TargetPort == "" {
			v.error(path+".target_port", "required", "target_port is required")
		}
		if sourceExists && targetExists {
			v.adjacency[edge.SourceNodeID] = append(v.adjacency[edge.SourceNodeID], edge.TargetNodeID)
			v.incoming[edge.TargetNodeID]++
			if targetDefinition, ok := v.definitions[edge.TargetNodeID]; ok && targetDefinition.Trigger {
				v.error(path+".target_node_id", "trigger_has_input", fmt.Sprintf("trigger node %q cannot have incoming edges", edge.TargetNodeID))
			}
		}
		if edge.Condition != "" {
			v.compileExpression(path+".condition", edge.Condition, true, "", edge.SourceNodeID)
		}
	}
	for nodeID := range v.adjacency {
		sort.Strings(v.adjacency[nodeID])
	}
}

func (v *workflowSpecValidator) validateTriggerRoots() {
	if len(v.triggerNodeIDs) == 0 {
		v.error("nodes", "trigger_required", "at least one trigger node is required")
		return
	}
	for _, nodeID := range v.triggerNodeIDs {
		if v.incoming[nodeID] > 0 {
			v.error(v.nodePaths[nodeID], "trigger_not_root", fmt.Sprintf("trigger node %q must be a graph root", nodeID))
		}
	}
}

func (v *workflowSpecValidator) validateAcyclic() {
	indegree := make(map[string]int, len(v.incoming))
	ready := make([]string, 0, len(v.nodes))
	for nodeID, count := range v.incoming {
		indegree[nodeID] = count
		if count == 0 {
			ready = append(ready, nodeID)
		}
	}
	sort.Strings(ready)
	for len(ready) > 0 {
		nodeID := ready[0]
		ready = ready[1:]
		v.topologicalOrder = append(v.topologicalOrder, nodeID)
		for _, targetID := range v.adjacency[nodeID] {
			indegree[targetID]--
			if indegree[targetID] == 0 {
				ready = append(ready, targetID)
				sort.Strings(ready)
			}
		}
	}
	if len(v.topologicalOrder) != len(v.nodes) {
		v.error("edges", "cycle", "workflow graph must be acyclic")
		v.topologicalOrder = nil
	}
}

func (v *workflowSpecValidator) validateReachability() {
	reachable := make(map[string]bool, len(v.nodes))
	queue := append([]string(nil), v.triggerNodeIDs...)
	for len(queue) > 0 {
		nodeID := queue[0]
		queue = queue[1:]
		if reachable[nodeID] {
			continue
		}
		reachable[nodeID] = true
		queue = append(queue, v.adjacency[nodeID]...)
	}
	for nodeID := range v.nodes {
		if !reachable[nodeID] {
			v.error(v.nodePaths[nodeID], "unreachable", fmt.Sprintf("node %q is not reachable from a trigger", nodeID))
		}
	}
}

func (v *workflowSpecValidator) compileExpression(path, source string, requireBoolean bool, consumerNode, edgeSource string) {
	if v.expressionEnv == nil {
		return
	}
	var (
		compiled *CompiledExpression
		err      error
	)
	if requireBoolean {
		compiled, err = v.expressionEnv.CompileBoolean(source)
	} else {
		compiled, err = v.expressionEnv.CompileValue(source)
	}
	if err != nil {
		v.error(path, "invalid_cel", err.Error())
		return
	}
	v.references = append(v.references, expressionReference{
		path:         path,
		consumerNode: consumerNode,
		edgeSource:   edgeSource,
		references:   compiled.ReferencedNodeIDs(),
	})
}

func (v *workflowSpecValidator) validateExpressionReferences() {
	for _, reference := range v.references {
		for _, nodeID := range reference.references {
			if _, exists := v.nodes[nodeID]; !exists {
				v.error(reference.path, "unknown_node_reference", fmt.Sprintf("CEL expression references unknown node %q", nodeID))
				continue
			}
			availableAt := reference.consumerNode
			allowSame := false
			if reference.edgeSource != "" {
				availableAt = reference.edgeSource
				allowSame = true
			}
			if availableAt == "" {
				continue
			}
			if nodeID == availableAt && allowSame {
				continue
			}
			if nodeID == availableAt || !v.pathExists(nodeID, availableAt) {
				v.error(reference.path, "unavailable_node_reference", fmt.Sprintf("node %q is not an upstream dependency available at this expression", nodeID))
			}
		}
	}
}

func (v *workflowSpecValidator) pathExists(source, target string) bool {
	visited := make(map[string]bool, len(v.nodes))
	queue := []string{source}
	for len(queue) > 0 {
		nodeID := queue[0]
		queue = queue[1:]
		if visited[nodeID] {
			continue
		}
		visited[nodeID] = true
		for _, next := range v.adjacency[nodeID] {
			if next == target {
				return true
			}
			queue = append(queue, next)
		}
	}
	return false
}

func (v *workflowSpecValidator) error(path, code, message string) {
	v.issues = append(v.issues, ValidationIssue{Path: path, Code: code, Message: message, Severity: ValidationSeverityError})
}

func (v *workflowSpecValidator) warning(path, code, message string) {
	v.issues = append(v.issues, ValidationIssue{Path: path, Code: code, Message: message, Severity: ValidationSeverityWarning})
}

func hasValidationErrors(issues []ValidationIssue) bool {
	for _, issue := range issues {
		if issue.Severity == ValidationSeverityError {
			return true
		}
	}
	return false
}

func sortValidationIssues(issues []ValidationIssue) {
	sort.SliceStable(issues, func(i, j int) bool {
		if issues[i].Path != issues[j].Path {
			return issues[i].Path < issues[j].Path
		}
		if issues[i].Severity != issues[j].Severity {
			return issues[i].Severity < issues[j].Severity
		}
		if issues[i].Code != issues[j].Code {
			return issues[i].Code < issues[j].Code
		}
		return issues[i].Message < issues[j].Message
	})
}
