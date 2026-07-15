package workflows

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
)

func TestValidateWorkflowSpecAcceptsParallelJoin(t *testing.T) {
	spec := validWorkflowSpec()
	spec.Nodes = append(spec.Nodes,
		NodeSpec{ID: "right", Type: NodeTypeJSONTransform, Config: json.RawMessage(`{"expression":"nodes.trigger"}`)},
		NodeSpec{ID: "join", Type: NodeTypeLog, InputBindings: map[string]string{
			"left":  "nodes.left",
			"right": "nodes.right",
		}},
	)
	spec.Edges = []EdgeSpec{
		{ID: "trigger-left", SourceNodeID: "trigger", TargetNodeID: "left"},
		{ID: "trigger-right", SourceNodeID: "trigger", TargetNodeID: "right"},
		{ID: "left-join", SourceNodeID: "left", TargetNodeID: "join"},
		{ID: "right-join", SourceNodeID: "right", TargetNodeID: "join"},
	}

	result := ValidateWorkflowSpec(spec)
	if !result.Valid {
		t.Fatalf("ValidateWorkflowSpec() valid = false, issues = %#v", result.Issues)
	}
	if !slices.Equal(result.TopologicalOrder, []string{"trigger", "left", "right", "join"}) {
		t.Fatalf("topological order = %#v", result.TopologicalOrder)
	}
}

func TestValidateWorkflowSpecRejectsCycle(t *testing.T) {
	spec := validWorkflowSpec()
	spec.Nodes = append(spec.Nodes, NodeSpec{ID: "second", Type: NodeTypeLog})
	spec.Edges = append(spec.Edges,
		EdgeSpec{ID: "left-second", SourceNodeID: "left", TargetNodeID: "second"},
		EdgeSpec{ID: "second-left", SourceNodeID: "second", TargetNodeID: "left"},
	)

	assertValidationCode(t, ValidateWorkflowSpec(spec), "cycle")
}

func TestValidateWorkflowSpecRejectsUnreachableNode(t *testing.T) {
	spec := validWorkflowSpec()
	spec.Nodes = append(spec.Nodes, NodeSpec{ID: "orphan", Type: NodeTypeLog})

	assertValidationCode(t, ValidateWorkflowSpec(spec), "unreachable")
}

func TestValidateWorkflowSpecRejectsDuplicateIdentifiers(t *testing.T) {
	tests := []struct {
		name string
		edit func(*WorkflowSpec)
		code string
	}{
		{
			name: "node",
			edit: func(spec *WorkflowSpec) {
				spec.Nodes = append(spec.Nodes, NodeSpec{ID: "left", Type: NodeTypeLog})
			},
			code: "duplicate_node_id",
		},
		{
			name: "edge id",
			edit: func(spec *WorkflowSpec) {
				spec.Edges = append(spec.Edges, EdgeSpec{ID: "trigger-left", SourceNodeID: "trigger", TargetNodeID: "left", TargetPort: "other"})
			},
			code: "duplicate_edge_id",
		},
		{
			name: "edge connection",
			edit: func(spec *WorkflowSpec) {
				spec.Edges = append(spec.Edges, EdgeSpec{ID: "duplicate", SourceNodeID: "trigger", TargetNodeID: "left"})
			},
			code: "duplicate_edge",
		},
		{
			name: "trigger id",
			edit: func(spec *WorkflowSpec) {
				spec.Nodes = append(spec.Nodes, NodeSpec{ID: "trigger-2", Type: NodeTypeManual})
				spec.Triggers = append(spec.Triggers, WorkflowTriggerSpec{ID: "manual", NodeID: "trigger-2", Kind: TriggerKindManual, Enabled: true})
			},
			code: "duplicate_trigger_id",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spec := validWorkflowSpec()
			test.edit(&spec)
			assertValidationCode(t, ValidateWorkflowSpec(spec), test.code)
		})
	}
}

func TestValidateWorkflowSpecRequiresTriggerRoot(t *testing.T) {
	spec := validWorkflowSpec()
	spec.Nodes = append(spec.Nodes, NodeSpec{ID: "upstream", Type: NodeTypeLog})
	spec.Edges = append(spec.Edges, EdgeSpec{ID: "upstream-trigger", SourceNodeID: "upstream", TargetNodeID: "trigger"})

	result := ValidateWorkflowSpec(spec)
	assertValidationCode(t, result, "trigger_has_input")
	assertValidationCode(t, result, "trigger_not_root")
}

func TestValidateWorkflowSpecChecksCELNodeReferences(t *testing.T) {
	t.Run("unknown", func(t *testing.T) {
		spec := validWorkflowSpec()
		spec.Nodes[1].InputExpression = "nodes.missing"
		assertValidationCode(t, ValidateWorkflowSpec(spec), "unknown_node_reference")
	})

	t.Run("not upstream", func(t *testing.T) {
		spec := validWorkflowSpec()
		spec.Nodes = append(spec.Nodes, NodeSpec{ID: "sibling", Type: NodeTypeLog})
		spec.Edges = append(spec.Edges, EdgeSpec{ID: "trigger-sibling", SourceNodeID: "trigger", TargetNodeID: "sibling"})
		spec.Nodes[1].InputExpression = "nodes.sibling"
		assertValidationCode(t, ValidateWorkflowSpec(spec), "unavailable_node_reference")
	})

	t.Run("edge can reference source", func(t *testing.T) {
		spec := validWorkflowSpec()
		spec.Edges[0].Condition = "nodes.trigger.enabled == true"
		result := ValidateWorkflowSpec(spec)
		if !result.Valid {
			t.Fatalf("ValidateWorkflowSpec() valid = false, issues = %#v", result.Issues)
		}
	})
}

func TestExpressionEnvironmentMapsAndBooleanConditions(t *testing.T) {
	environment, err := NewExpressionEnvironment()
	if err != nil {
		t.Fatalf("NewExpressionEnvironment() error = %v", err)
	}
	valueExpression, err := environment.CompileValue(`{"answer": nodes.agent.result, "topic": trigger.topic}`)
	if err != nil {
		t.Fatalf("CompileValue() error = %v", err)
	}
	values := ExpressionContext{
		Trigger: map[string]any{"topic": "workflow.done"},
		Nodes:   map[string]any{"agent": map[string]any{"result": 42}},
	}
	value, err := valueExpression.Evaluate(context.Background(), values)
	if err != nil {
		t.Fatalf("Evaluate() error = %v", err)
	}
	object, ok := value.(map[string]any)
	if !ok || object["topic"] != "workflow.done" || object["answer"] != int64(42) {
		t.Fatalf("Evaluate() value = %#v", value)
	}

	condition, err := environment.CompileBoolean(`nodes.agent.result > 40`)
	if err != nil {
		t.Fatalf("CompileBoolean() error = %v", err)
	}
	matched, err := condition.EvaluateBool(context.Background(), values)
	if err != nil || !matched {
		t.Fatalf("EvaluateBool() = %v, %v", matched, err)
	}
}

func TestValidateWorkflowSpecWarnsOnSideEffectRetry(t *testing.T) {
	spec := validWorkflowSpec()
	spec.Nodes[1] = NodeSpec{
		ID:     "left",
		Type:   NodeTypeCommand,
		Config: json.RawMessage(`{"command":"echo"}`),
		Retry:  RetryPolicy{MaxAttempts: 2},
	}
	result := ValidateWorkflowSpec(spec)
	if !result.Valid {
		t.Fatalf("ValidateWorkflowSpec() valid = false, issues = %#v", result.Issues)
	}
	assertValidationCode(t, result, "side_effect_retry")
}

func validWorkflowSpec() WorkflowSpec {
	return WorkflowSpec{
		Name: "validation test",
		Nodes: []NodeSpec{
			{ID: "trigger", Type: NodeTypeManual},
			{ID: "left", Type: NodeTypeLog},
		},
		Edges: []EdgeSpec{
			{ID: "trigger-left", SourceNodeID: "trigger", TargetNodeID: "left"},
		},
		Triggers: []WorkflowTriggerSpec{
			{ID: "manual", NodeID: "trigger", Kind: TriggerKindManual, Enabled: true},
		},
	}
}

func assertValidationCode(t *testing.T, result ValidationResult, code string) {
	t.Helper()
	for _, issue := range result.Issues {
		if issue.Code == code {
			return
		}
	}
	t.Fatalf("validation issues %#v do not contain code %q", result.Issues, code)
}
