package workflows

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/google/cel-go/cel"
	exprpb "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// ExpressionContext is the complete, read-only CEL activation exposed to
// workflow bindings and conditions. All variables intentionally use dyn so a
// published workflow is not coupled to one node's concrete output schema.
type ExpressionContext struct {
	Trigger  any
	Nodes    map[string]any
	Workflow any
	Run      any
}

type ExpressionEnvironment struct {
	env *cel.Env
}

type CompiledExpression struct {
	source            string
	program           cel.Program
	outputType        string
	referencedNodeIDs []string
}

func NewExpressionEnvironment() (*ExpressionEnvironment, error) {
	env, err := cel.NewEnv(
		cel.Variable("trigger", cel.DynType),
		cel.Variable("nodes", cel.DynType),
		cel.Variable("workflow", cel.DynType),
		cel.Variable("run", cel.DynType),
	)
	if err != nil {
		return nil, fmt.Errorf("create workflow CEL environment: %w", err)
	}
	return &ExpressionEnvironment{env: env}, nil
}

// CompileValue compiles an input binding or transform expression. Empty
// expressions are rejected instead of being interpreted as null.
func (e *ExpressionEnvironment) CompileValue(source string) (*CompiledExpression, error) {
	return e.compile(source, false)
}

// CompileBoolean compiles an edge or condition expression and requires a
// statically boolean result.
func (e *ExpressionEnvironment) CompileBoolean(source string) (*CompiledExpression, error) {
	return e.compile(source, true)
}

func (e *ExpressionEnvironment) compile(source string, requireBoolean bool) (*CompiledExpression, error) {
	if e == nil || e.env == nil {
		return nil, fmt.Errorf("workflow CEL environment is required")
	}
	source = strings.TrimSpace(source)
	if source == "" {
		return nil, fmt.Errorf("CEL expression is required")
	}
	ast, issues := e.env.Compile(source)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("compile CEL expression: %w", issues.Err())
	}
	if requireBoolean && !ast.OutputType().IsExactType(cel.BoolType) {
		return nil, fmt.Errorf("CEL expression must return bool, got %s", cel.FormatCELType(ast.OutputType()))
	}
	program, err := e.env.Program(ast)
	if err != nil {
		return nil, fmt.Errorf("create CEL program: %w", err)
	}
	checked, err := cel.AstToCheckedExpr(ast)
	if err != nil {
		return nil, fmt.Errorf("convert checked CEL expression: %w", err)
	}
	references := make(map[string]struct{})
	collectReferencedNodeIDs(checked.GetExpr(), references)
	referencedNodeIDs := make([]string, 0, len(references))
	for nodeID := range references {
		referencedNodeIDs = append(referencedNodeIDs, nodeID)
	}
	sort.Strings(referencedNodeIDs)
	return &CompiledExpression{
		source:            source,
		program:           program,
		outputType:        cel.FormatCELType(ast.OutputType()),
		referencedNodeIDs: referencedNodeIDs,
	}, nil
}

func (e *CompiledExpression) Source() string {
	if e == nil {
		return ""
	}
	return e.source
}

func (e *CompiledExpression) OutputType() string {
	if e == nil {
		return ""
	}
	return e.outputType
}

func (e *CompiledExpression) ReferencedNodeIDs() []string {
	if e == nil {
		return nil
	}
	return append([]string(nil), e.referencedNodeIDs...)
}

func (e *CompiledExpression) Evaluate(ctx context.Context, values ExpressionContext) (any, error) {
	if e == nil || e.program == nil {
		return nil, fmt.Errorf("compiled CEL expression is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	activation := map[string]any{
		"trigger":  nonNilExpressionValue(values.Trigger),
		"nodes":    nonNilNodeValues(values.Nodes),
		"workflow": nonNilExpressionValue(values.Workflow),
		"run":      nonNilExpressionValue(values.Run),
	}
	value, _, err := e.program.ContextEval(ctx, activation)
	if err != nil {
		return nil, fmt.Errorf("evaluate CEL expression: %w", err)
	}
	native, err := value.ConvertToNative(reflect.TypeOf((*any)(nil)).Elem())
	if err != nil {
		return nil, fmt.Errorf("convert CEL expression result: %w", err)
	}
	return normalizeCELNative(native), nil
}

func (e *CompiledExpression) EvaluateBool(ctx context.Context, values ExpressionContext) (bool, error) {
	value, err := e.Evaluate(ctx, values)
	if err != nil {
		return false, err
	}
	result, ok := value.(bool)
	if !ok {
		return false, fmt.Errorf("CEL expression returned %T, want bool", value)
	}
	return result, nil
}

func nonNilExpressionValue(value any) any {
	if value == nil {
		return map[string]any{}
	}
	return value
}

func nonNilNodeValues(value map[string]any) map[string]any {
	if value == nil {
		return map[string]any{}
	}
	return value
}

func normalizeCELNative(value any) any {
	switch typed := value.(type) {
	case map[any]any:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[fmt.Sprint(key)] = normalizeCELNative(item)
		}
		return result
	case map[string]any:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[key] = normalizeCELNative(item)
		}
		return result
	case []any:
		result := make([]any, len(typed))
		for index, item := range typed {
			result[index] = normalizeCELNative(item)
		}
		return result
	default:
		return value
	}
}

func collectReferencedNodeIDs(expression *exprpb.Expr, references map[string]struct{}) {
	if expression == nil {
		return
	}
	if selectExpr := expression.GetSelectExpr(); selectExpr != nil {
		if ident := selectExpr.Operand.GetIdentExpr(); ident != nil && ident.Name == "nodes" {
			references[selectExpr.Field] = struct{}{}
		}
		collectReferencedNodeIDs(selectExpr.Operand, references)
		return
	}
	if callExpr := expression.GetCallExpr(); callExpr != nil {
		if callExpr.Function == "_[_]" && len(callExpr.Args) == 2 {
			if ident := callExpr.Args[0].GetIdentExpr(); ident != nil && ident.Name == "nodes" {
				if constant := callExpr.Args[1].GetConstExpr(); constant != nil {
					if nodeID := constant.GetStringValue(); nodeID != "" {
						references[nodeID] = struct{}{}
					}
				}
			}
		}
		if callExpr.Target != nil {
			collectReferencedNodeIDs(callExpr.Target, references)
		}
		for _, argument := range callExpr.Args {
			collectReferencedNodeIDs(argument, references)
		}
		return
	}
	if listExpr := expression.GetListExpr(); listExpr != nil {
		for _, element := range listExpr.Elements {
			collectReferencedNodeIDs(element, references)
		}
		return
	}
	if structExpr := expression.GetStructExpr(); structExpr != nil {
		for _, entry := range structExpr.Entries {
			collectReferencedNodeIDs(entry.GetMapKey(), references)
			collectReferencedNodeIDs(entry.Value, references)
		}
		return
	}
	if comprehension := expression.GetComprehensionExpr(); comprehension != nil {
		collectReferencedNodeIDs(comprehension.IterRange, references)
		collectReferencedNodeIDs(comprehension.AccuInit, references)
		collectReferencedNodeIDs(comprehension.LoopCondition, references)
		collectReferencedNodeIDs(comprehension.LoopStep, references)
		collectReferencedNodeIDs(comprehension.Result, references)
	}
}
