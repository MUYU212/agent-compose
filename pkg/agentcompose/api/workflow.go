package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/structpb"

	"agent-compose/pkg/workflows"
	agentcomposev2 "agent-compose/proto/agentcompose/v2"
)

// WorkflowSpecFromProto converts the public workflow document into the
// immutable domain representation. Dynamic configuration is encoded as JSON
// so published revisions do not depend on protobuf implementation details.
func WorkflowSpecFromProto(spec *agentcomposev2.WorkflowSpec) (workflows.WorkflowSpec, error) {
	if spec == nil {
		return workflows.WorkflowSpec{}, fmt.Errorf("workflow spec is required")
	}
	result := workflows.WorkflowSpec{
		Name:        spec.GetName(),
		Description: spec.GetDescription(),
		Labels:      cloneWorkflowLabels(spec.GetLabels()),
	}
	if settings := spec.GetSettings(); settings != nil {
		concurrency, err := WorkflowConcurrencyFromProto(settings.GetConcurrencyPolicy())
		if err != nil {
			return workflows.WorkflowSpec{}, err
		}
		defaultTimeout, err := workflowUint64ToInt64("default_node_timeout_ms", settings.GetDefaultNodeTimeoutMs())
		if err != nil {
			return workflows.WorkflowSpec{}, err
		}
		result.Settings = workflows.WorkflowSettings{
			ConcurrencyPolicy:    concurrency,
			MaxParallelNodes:     int(settings.GetMaxParallelNodes()),
			MaxEventChainDepth:   int(settings.GetMaxEventChainDepth()),
			DefaultNodeTimeoutMs: defaultTimeout,
		}
	}
	result.Nodes = make([]workflows.NodeSpec, 0, len(spec.GetNodes()))
	for i, item := range spec.GetNodes() {
		if item == nil {
			return workflows.WorkflowSpec{}, fmt.Errorf("nodes[%d] is required", i)
		}
		config, err := workflowStructToJSON(item.GetConfig())
		if err != nil {
			return workflows.WorkflowSpec{}, fmt.Errorf("nodes[%d].config: %w", i, err)
		}
		timeout, err := workflowUint64ToInt64(fmt.Sprintf("nodes[%d].timeout_ms", i), item.GetTimeoutMs())
		if err != nil {
			return workflows.WorkflowSpec{}, err
		}
		failurePolicy, err := WorkflowFailurePolicyFromProto(item.GetFailurePolicy())
		if err != nil {
			return workflows.WorkflowSpec{}, fmt.Errorf("nodes[%d].failure_policy: %w", i, err)
		}
		node := workflows.NodeSpec{
			ID:              item.GetNodeId(),
			Name:            item.GetName(),
			Type:            workflows.NodeType(item.GetType()),
			Version:         item.GetVersion(),
			Config:          config,
			InputBindings:   cloneWorkflowLabels(item.GetInputBindings()),
			InputExpression: item.GetInputExpression(),
			TimeoutMs:       timeout,
			FailurePolicy:   failurePolicy,
			SandboxGroup:    item.GetSandboxGroup(),
			Labels:          cloneWorkflowLabels(item.GetLabels()),
		}
		if retry := item.GetRetry(); retry != nil {
			initialBackoff, err := workflowUint64ToInt64(fmt.Sprintf("nodes[%d].retry.initial_backoff_ms", i), retry.GetInitialBackoffMs())
			if err != nil {
				return workflows.WorkflowSpec{}, err
			}
			maxBackoff, err := workflowUint64ToInt64(fmt.Sprintf("nodes[%d].retry.max_backoff_ms", i), retry.GetMaxBackoffMs())
			if err != nil {
				return workflows.WorkflowSpec{}, err
			}
			node.Retry = workflows.RetryPolicy{
				MaxAttempts:      int(retry.GetMaxAttempts()),
				InitialBackoffMs: initialBackoff,
				MaxBackoffMs:     maxBackoff,
				Multiplier:       retry.GetMultiplier(),
			}
		}
		if position := item.GetPosition(); position != nil {
			node.Position = workflows.NodePosition{X: position.GetX(), Y: position.GetY()}
		}
		result.Nodes = append(result.Nodes, node)
	}
	result.Edges = make([]workflows.EdgeSpec, 0, len(spec.GetEdges()))
	for i, item := range spec.GetEdges() {
		if item == nil {
			return workflows.WorkflowSpec{}, fmt.Errorf("edges[%d] is required", i)
		}
		result.Edges = append(result.Edges, workflows.EdgeSpec{
			ID:           item.GetEdgeId(),
			SourceNodeID: item.GetSourceNodeId(),
			SourcePort:   item.GetSourcePort(),
			TargetNodeID: item.GetTargetNodeId(),
			TargetPort:   item.GetTargetPort(),
			Condition:    item.GetCondition(),
		})
	}
	result.Triggers = make([]workflows.WorkflowTriggerSpec, 0, len(spec.GetTriggers()))
	for i, item := range spec.GetTriggers() {
		if item == nil {
			return workflows.WorkflowSpec{}, fmt.Errorf("triggers[%d] is required", i)
		}
		kind, err := WorkflowTriggerKindFromProto(item.GetKind())
		if err != nil {
			return workflows.WorkflowSpec{}, fmt.Errorf("triggers[%d].kind: %w", i, err)
		}
		config, err := workflowStructToJSON(item.GetConfig())
		if err != nil {
			return workflows.WorkflowSpec{}, fmt.Errorf("triggers[%d].config: %w", i, err)
		}
		result.Triggers = append(result.Triggers, workflows.WorkflowTriggerSpec{
			ID:      item.GetTriggerId(),
			NodeID:  item.GetNodeId(),
			Name:    item.GetName(),
			Kind:    kind,
			Enabled: item.GetEnabled(),
			Config:  config,
		})
	}
	return result, nil
}

func WorkflowSpecToProto(spec workflows.WorkflowSpec) (*agentcomposev2.WorkflowSpec, error) {
	settings, err := WorkflowSettingsToProto(spec.Settings)
	if err != nil {
		return nil, err
	}
	result := &agentcomposev2.WorkflowSpec{
		Name:        spec.Name,
		Description: spec.Description,
		Settings:    settings,
		Labels:      cloneWorkflowLabels(spec.Labels),
		Nodes:       make([]*agentcomposev2.WorkflowNode, 0, len(spec.Nodes)),
		Edges:       make([]*agentcomposev2.WorkflowEdge, 0, len(spec.Edges)),
		Triggers:    make([]*agentcomposev2.WorkflowTriggerSpec, 0, len(spec.Triggers)),
	}
	for i, item := range spec.Nodes {
		config, err := workflowJSONToStruct(item.Config)
		if err != nil {
			return nil, fmt.Errorf("nodes[%d].config: %w", i, err)
		}
		timeout, err := workflowInt64ToUint64(fmt.Sprintf("nodes[%d].timeout_ms", i), item.TimeoutMs)
		if err != nil {
			return nil, err
		}
		initialBackoff, err := workflowInt64ToUint64(fmt.Sprintf("nodes[%d].retry.initial_backoff_ms", i), item.Retry.InitialBackoffMs)
		if err != nil {
			return nil, err
		}
		maxBackoff, err := workflowInt64ToUint64(fmt.Sprintf("nodes[%d].retry.max_backoff_ms", i), item.Retry.MaxBackoffMs)
		if err != nil {
			return nil, err
		}
		result.Nodes = append(result.Nodes, &agentcomposev2.WorkflowNode{
			NodeId:          item.ID,
			Name:            item.Name,
			Type:            string(item.Type),
			Version:         item.Version,
			Config:          config,
			InputBindings:   cloneWorkflowLabels(item.InputBindings),
			InputExpression: item.InputExpression,
			TimeoutMs:       timeout,
			Retry: &agentcomposev2.WorkflowRetryPolicy{
				MaxAttempts:      workflowIntToUint32(item.Retry.MaxAttempts),
				InitialBackoffMs: initialBackoff,
				MaxBackoffMs:     maxBackoff,
				Multiplier:       item.Retry.Multiplier,
			},
			FailurePolicy: WorkflowFailurePolicyToProto(item.FailurePolicy),
			SandboxGroup:  item.SandboxGroup,
			Position:      &agentcomposev2.WorkflowNodePosition{X: item.Position.X, Y: item.Position.Y},
			Labels:        cloneWorkflowLabels(item.Labels),
		})
	}
	for _, item := range spec.Edges {
		result.Edges = append(result.Edges, &agentcomposev2.WorkflowEdge{
			EdgeId:       item.ID,
			SourceNodeId: item.SourceNodeID,
			SourcePort:   item.SourcePort,
			TargetNodeId: item.TargetNodeID,
			TargetPort:   item.TargetPort,
			Condition:    item.Condition,
		})
	}
	for i, item := range spec.Triggers {
		config, err := workflowJSONToStruct(item.Config)
		if err != nil {
			return nil, fmt.Errorf("triggers[%d].config: %w", i, err)
		}
		result.Triggers = append(result.Triggers, &agentcomposev2.WorkflowTriggerSpec{
			TriggerId: item.ID,
			NodeId:    item.NodeID,
			Name:      item.Name,
			Kind:      WorkflowTriggerKindToProto(item.Kind),
			Enabled:   item.Enabled,
			Config:    config,
		})
	}
	return result, nil
}

func WorkflowSettingsToProto(settings workflows.WorkflowSettings) (*agentcomposev2.WorkflowRunSettings, error) {
	defaultTimeout, err := workflowInt64ToUint64("default_node_timeout_ms", settings.DefaultNodeTimeoutMs)
	if err != nil {
		return nil, err
	}
	return &agentcomposev2.WorkflowRunSettings{
		ConcurrencyPolicy:    WorkflowConcurrencyToProto(settings.ConcurrencyPolicy),
		MaxParallelNodes:     workflowIntToUint32(settings.MaxParallelNodes),
		MaxEventChainDepth:   workflowIntToUint32(settings.MaxEventChainDepth),
		DefaultNodeTimeoutMs: defaultTimeout,
	}, nil
}

func WorkflowSummaryToProto(item workflows.Workflow, draft *workflows.WorkflowDraft, spec *workflows.WorkflowSpec) *agentcomposev2.WorkflowSummary {
	nodeCount := 0
	triggerCount := 0
	if spec != nil {
		nodeCount = len(spec.Nodes)
		triggerCount = len(spec.Triggers)
	}
	draftHash := ""
	if draft != nil {
		draftHash = draft.SpecHash
	}
	return &agentcomposev2.WorkflowSummary{
		WorkflowId:      item.ID,
		Name:            item.Name,
		Description:     item.Description,
		Enabled:         item.Enabled,
		CurrentRevision: workflowInt64ToUint64Lossless(item.CurrentRevision),
		CurrentSpecHash: item.SpecHash,
		DraftSpecHash:   draftHash,
		NodeCount:       workflowIntToUint32(nodeCount),
		TriggerCount:    workflowIntToUint32(triggerCount),
		CreatedAt:       FormatProjectTime(item.CreatedAt),
		UpdatedAt:       FormatProjectTime(item.UpdatedAt),
		DeletedAt:       FormatProjectTime(item.RemovedAt),
	}
}

func WorkflowDraftToProto(item workflows.WorkflowDraft) (*agentcomposev2.WorkflowDraft, error) {
	spec, err := workflows.DecodeWorkflowSpec(item.SpecJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow draft %s: %w", item.WorkflowID, err)
	}
	protoSpec, err := WorkflowSpecToProto(spec)
	if err != nil {
		return nil, err
	}
	return &agentcomposev2.WorkflowDraft{
		WorkflowId:   item.WorkflowID,
		Spec:         protoSpec,
		SpecHash:     item.SpecHash,
		DraftVersion: workflowInt64ToUint64Lossless(item.Version),
		CreatedAt:    FormatProjectTime(item.CreatedAt),
		UpdatedAt:    FormatProjectTime(item.UpdatedAt),
	}, nil
}

func WorkflowRevisionToProto(item workflows.WorkflowRevision, includeSpec bool) (*agentcomposev2.WorkflowRevision, error) {
	result := &agentcomposev2.WorkflowRevision{
		WorkflowId: item.WorkflowID,
		Revision:   workflowInt64ToUint64Lossless(item.Revision),
		SpecHash:   item.SpecHash,
		CreatedAt:  FormatProjectTime(item.CreatedAt),
	}
	if includeSpec {
		spec, err := workflows.DecodeWorkflowSpec(item.SpecJSON)
		if err != nil {
			return nil, fmt.Errorf("decode workflow revision %s/%d: %w", item.WorkflowID, item.Revision, err)
		}
		result.Spec, err = WorkflowSpecToProto(spec)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func WorkflowTriggerToProto(item workflows.WorkflowTrigger) (*agentcomposev2.WorkflowTrigger, error) {
	config, err := workflowJSONToStruct(json.RawMessage(item.ConfigJSON))
	if err != nil {
		return nil, fmt.Errorf("decode workflow trigger %s: %w", item.ID, err)
	}
	return &agentcomposev2.WorkflowTrigger{
		WorkflowId:       item.WorkflowID,
		WorkflowRevision: workflowInt64ToUint64Lossless(item.Revision),
		TriggerId:        item.ID,
		NodeId:           item.NodeID,
		Name:             item.Name,
		Kind:             WorkflowTriggerKindToProto(item.Kind),
		Enabled:          item.Enabled,
		Config:           config,
		NextRunAt:        FormatProjectTime(item.NextFireAt),
		UpdatedAt:        FormatProjectTime(item.UpdatedAt),
	}, nil
}

func WorkflowToProto(item workflows.Workflow, draft *workflows.WorkflowDraft, revision *workflows.WorkflowRevision, triggers []workflows.WorkflowTrigger) (*agentcomposev2.Workflow, error) {
	var draftProto *agentcomposev2.WorkflowDraft
	var revisionProto *agentcomposev2.WorkflowRevision
	var currentSpec *workflows.WorkflowSpec
	var err error
	if draft != nil {
		draftProto, err = WorkflowDraftToProto(*draft)
		if err != nil {
			return nil, err
		}
		spec, decodeErr := workflows.DecodeWorkflowSpec(draft.SpecJSON)
		if decodeErr != nil {
			return nil, decodeErr
		}
		currentSpec = &spec
	}
	if revision != nil {
		revisionProto, err = WorkflowRevisionToProto(*revision, revision.SpecJSON != "")
		if err != nil {
			return nil, err
		}
		if currentSpec == nil && revision.SpecJSON != "" {
			spec, decodeErr := workflows.DecodeWorkflowSpec(revision.SpecJSON)
			if decodeErr != nil {
				return nil, decodeErr
			}
			currentSpec = &spec
		}
	}
	triggerProtos := make([]*agentcomposev2.WorkflowTrigger, 0, len(triggers))
	for _, trigger := range triggers {
		value, convertErr := WorkflowTriggerToProto(trigger)
		if convertErr != nil {
			return nil, convertErr
		}
		triggerProtos = append(triggerProtos, value)
	}
	return &agentcomposev2.Workflow{
		Summary:         WorkflowSummaryToProto(item, draft, currentSpec),
		Draft:           draftProto,
		CurrentRevision: revisionProto,
		Triggers:        triggerProtos,
	}, nil
}

func WorkflowValidationIssuesToProto(items []workflows.ValidationIssue) []*agentcomposev2.WorkflowValidationIssue {
	result := make([]*agentcomposev2.WorkflowValidationIssue, 0, len(items))
	for _, item := range items {
		severity := agentcomposev2.WorkflowValidationSeverity_WORKFLOW_VALIDATION_SEVERITY_UNSPECIFIED
		switch item.Severity {
		case workflows.ValidationSeverityWarning:
			severity = agentcomposev2.WorkflowValidationSeverity_WORKFLOW_VALIDATION_SEVERITY_WARNING
		case workflows.ValidationSeverityError:
			severity = agentcomposev2.WorkflowValidationSeverity_WORKFLOW_VALIDATION_SEVERITY_ERROR
		}
		result = append(result, &agentcomposev2.WorkflowValidationIssue{
			Severity:  severity,
			Code:      item.Code,
			Path:      item.Path,
			Message:   item.Message,
			NodeId:    item.NodeID,
			EdgeId:    item.EdgeID,
			TriggerId: item.TriggerID,
		})
	}
	return result
}

func WorkflowNodeDefinitionToProto(item workflows.NodeDefinition) (*agentcomposev2.WorkflowNodeTypeDescriptor, error) {
	configSchema, err := workflowJSONToStruct(item.ConfigSchema)
	if err != nil {
		return nil, fmt.Errorf("%s config schema: %w", item.Type, err)
	}
	inputSchema, err := workflowJSONToStruct(item.InputSchema)
	if err != nil {
		return nil, fmt.Errorf("%s input schema: %w", item.Type, err)
	}
	outputSchema, err := workflowJSONToStruct(item.OutputSchema)
	if err != nil {
		return nil, fmt.Errorf("%s output schema: %w", item.Type, err)
	}
	return &agentcomposev2.WorkflowNodeTypeDescriptor{
		Type:            string(item.Type),
		Version:         item.Version,
		DisplayName:     item.DisplayName,
		Description:     item.Description,
		Category:        string(item.Category),
		ConfigSchema:    configSchema,
		InputSchema:     inputSchema,
		OutputSchema:    outputSchema,
		HasSideEffects:  item.SideEffect,
		IsTrigger:       item.Trigger,
		SupportsRetries: item.SupportsRetries,
		RequiresSandbox: item.RequiresSandbox,
	}, nil
}

func WorkflowRunToProto(item workflows.WorkflowRun) (*agentcomposev2.WorkflowRun, error) {
	input, err := workflowJSONToValue(item.InputJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow run %s input: %w", item.ID, err)
	}
	output, err := workflowJSONToValue(item.OutputJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow run %s output: %w", item.ID, err)
	}
	return &agentcomposev2.WorkflowRun{
		RunId:              item.ID,
		WorkflowId:         item.WorkflowID,
		WorkflowName:       item.WorkflowName,
		WorkflowRevision:   workflowInt64ToUint64Lossless(item.Revision),
		SpecHash:           item.SpecHash,
		TriggerId:          item.TriggerID,
		TriggerNodeId:      item.TriggerNodeID,
		Status:             WorkflowRunStatusToProto(item.Status),
		Input:              input,
		Output:             output,
		ClientRequestId:    item.ClientRequestID,
		CorrelationId:      item.CorrelationID,
		ParentEventId:      item.ParentEventID,
		ParentRunId:        item.ParentRunID,
		EventChainDepth:    workflowIntToUint32(item.EventChainDepth),
		TotalNodeCount:     workflowIntToUint32(item.TotalNodeCount),
		CompletedNodeCount: workflowIntToUint32(item.CompletedNodeCount),
		FailedNodeCount:    workflowIntToUint32(item.FailedNodeCount),
		Error:              item.Error,
		CancelReason:       item.CancelReason,
		CreatedAt:          FormatProjectTime(item.CreatedAt),
		StartedAt:          FormatProjectTime(item.StartedAt),
		CompletedAt:        FormatProjectTime(item.CompletedAt),
		UpdatedAt:          FormatProjectTime(item.UpdatedAt),
		DurationMs:         workflowDurationMs(item.StartedAt, item.CompletedAt),
		CancelRequestedAt:  FormatProjectTime(item.CancelRequestedAt),
	}, nil
}

func WorkflowRunDetailToProto(item workflows.WorkflowRunDetail) (*agentcomposev2.WorkflowRunDetail, error) {
	summary, err := WorkflowRunToProto(item.Run)
	if err != nil {
		return nil, err
	}
	nodes := make([]*agentcomposev2.WorkflowNodeRun, 0, len(item.NodeRuns))
	for _, node := range item.NodeRuns {
		value, convertErr := WorkflowNodeRunToProto(node)
		if convertErr != nil {
			return nil, convertErr
		}
		nodes = append(nodes, value)
	}
	return &agentcomposev2.WorkflowRunDetail{Summary: summary, NodeRuns: nodes}, nil
}

func WorkflowNodeRunToProto(item workflows.WorkflowNodeRun) (*agentcomposev2.WorkflowNodeRun, error) {
	input, err := workflowJSONToValue(item.InputJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow node %s input: %w", item.NodeID, err)
	}
	output, err := workflowJSONToValue(item.OutputJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow node %s output: %w", item.NodeID, err)
	}
	artifacts := make([]*agentcomposev2.WorkflowArtifact, 0, len(item.Artifacts))
	for _, artifact := range item.Artifacts {
		artifacts = append(artifacts, WorkflowArtifactToProto(artifact))
	}
	return &agentcomposev2.WorkflowNodeRun{
		RunId:            item.RunID,
		WorkflowId:       item.WorkflowID,
		WorkflowRevision: workflowInt64ToUint64Lossless(item.Revision),
		NodeId:           item.NodeID,
		NodeName:         item.NodeName,
		NodeType:         string(item.NodeType),
		Status:           WorkflowNodeStatusToProto(item.Status),
		Input:            input,
		Output:           output,
		RawOutput:        item.RawOutput,
		Error:            item.Error,
		CurrentAttempt:   workflowIntToUint32(item.AttemptCount),
		MaxAttempts:      workflowIntToUint32(item.MaxAttempts),
		SandboxId:        item.SandboxID,
		LeaseOwner:       item.LeaseOwner,
		LeaseExpiresAt:   FormatProjectTime(item.LeaseUntil),
		Artifacts:        artifacts,
		CreatedAt:        FormatProjectTime(item.CreatedAt),
		ReadyAt:          FormatProjectTime(item.ReadyAt),
		StartedAt:        FormatProjectTime(item.StartedAt),
		CompletedAt:      FormatProjectTime(item.CompletedAt),
		UpdatedAt:        FormatProjectTime(item.UpdatedAt),
		DurationMs:       workflowDurationMs(item.StartedAt, item.CompletedAt),
	}, nil
}

func WorkflowNodeAttemptToProto(item workflows.WorkflowNodeAttempt) (*agentcomposev2.WorkflowNodeAttempt, error) {
	input, err := workflowJSONToValue(item.InputJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow attempt %s input: %w", item.ID, err)
	}
	output, err := workflowJSONToValue(item.OutputJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow attempt %s output: %w", item.ID, err)
	}
	artifacts := make([]*agentcomposev2.WorkflowArtifact, 0, len(item.Artifacts))
	for _, artifact := range item.Artifacts {
		artifacts = append(artifacts, WorkflowArtifactToProto(artifact))
	}
	return &agentcomposev2.WorkflowNodeAttempt{
		AttemptId:       item.ID,
		RunId:           item.RunID,
		NodeId:          item.NodeID,
		Attempt:         workflowIntToUint32(item.Number),
		ExecutionId:     item.ExecutionID,
		IdempotencyKey:  item.IdempotencyKey,
		Status:          WorkflowAttemptStatusToProto(item.Status),
		Input:           input,
		Output:          output,
		RawOutput:       item.RawOutput,
		Error:           item.Error,
		OutputTruncated: item.OutputTruncated,
		Artifacts:       artifacts,
		CreatedAt:       FormatProjectTime(item.CreatedAt),
		StartedAt:       FormatProjectTime(item.StartedAt),
		CompletedAt:     FormatProjectTime(item.CompletedAt),
		DurationMs:      workflowDurationMs(item.StartedAt, item.CompletedAt),
	}, nil
}

func WorkflowArtifactToProto(item workflows.WorkflowArtifact) *agentcomposev2.WorkflowArtifact {
	return &agentcomposev2.WorkflowArtifact{
		ArtifactId: item.ID,
		Name:       item.Name,
		MediaType:  item.MediaType,
		Path:       item.Path,
		SizeBytes:  workflowInt64ToUint64Lossless(item.SizeBytes),
		Sha256:     item.SHA256,
		Truncated:  item.Truncated,
	}
}

func WorkflowRunEventToProto(item workflows.WorkflowRunEvent) (*agentcomposev2.WorkflowRunEvent, error) {
	data, err := workflowJSONToValue(item.PayloadJSON)
	if err != nil {
		return nil, fmt.Errorf("decode workflow event %s payload: %w", item.ID, err)
	}
	return &agentcomposev2.WorkflowRunEvent{
		EventId:    item.ID,
		RunId:      item.RunID,
		Sequence:   workflowInt64ToUint64Lossless(item.Sequence),
		Type:       WorkflowRunEventTypeToProto(item.Type),
		NodeId:     item.NodeID,
		AttemptId:  item.AttemptID,
		RunStatus:  WorkflowRunStatusToProto(item.RunStatus),
		NodeStatus: WorkflowNodeStatusToProto(item.NodeStatus),
		Data:       data,
		CreatedAt:  FormatProjectTime(item.CreatedAt),
	}, nil
}

func WorkflowTriggerKindFromProto(kind agentcomposev2.WorkflowTriggerKind) (workflows.TriggerKind, error) {
	switch kind {
	case agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_UNSPECIFIED:
		return "", nil
	case agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_MANUAL:
		return workflows.TriggerKindManual, nil
	case agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_CRON:
		return workflows.TriggerKindCron, nil
	case agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_INTERVAL:
		return workflows.TriggerKindInterval, nil
	case agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_WEBHOOK:
		return workflows.TriggerKindWebhook, nil
	case agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_EVENT:
		return workflows.TriggerKindEvent, nil
	default:
		return "", fmt.Errorf("unsupported workflow trigger kind %d", kind)
	}
}

func WorkflowTriggerKindToProto(kind workflows.TriggerKind) agentcomposev2.WorkflowTriggerKind {
	switch kind {
	case workflows.TriggerKindManual:
		return agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_MANUAL
	case workflows.TriggerKindCron:
		return agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_CRON
	case workflows.TriggerKindInterval:
		return agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_INTERVAL
	case workflows.TriggerKindWebhook:
		return agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_WEBHOOK
	case workflows.TriggerKindEvent:
		return agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_EVENT
	default:
		return agentcomposev2.WorkflowTriggerKind_WORKFLOW_TRIGGER_KIND_UNSPECIFIED
	}
}

func WorkflowConcurrencyFromProto(value agentcomposev2.WorkflowRunConcurrencyPolicy) (workflows.WorkflowConcurrencyPolicy, error) {
	switch value {
	case agentcomposev2.WorkflowRunConcurrencyPolicy_WORKFLOW_RUN_CONCURRENCY_POLICY_UNSPECIFIED:
		return "", nil
	case agentcomposev2.WorkflowRunConcurrencyPolicy_WORKFLOW_RUN_CONCURRENCY_POLICY_SERIAL:
		return workflows.WorkflowConcurrencySerial, nil
	case agentcomposev2.WorkflowRunConcurrencyPolicy_WORKFLOW_RUN_CONCURRENCY_POLICY_PARALLEL:
		return workflows.WorkflowConcurrencyParallel, nil
	default:
		return "", fmt.Errorf("unsupported workflow concurrency policy %d", value)
	}
}

func WorkflowConcurrencyToProto(value workflows.WorkflowConcurrencyPolicy) agentcomposev2.WorkflowRunConcurrencyPolicy {
	switch value {
	case workflows.WorkflowConcurrencySerial:
		return agentcomposev2.WorkflowRunConcurrencyPolicy_WORKFLOW_RUN_CONCURRENCY_POLICY_SERIAL
	case workflows.WorkflowConcurrencyParallel:
		return agentcomposev2.WorkflowRunConcurrencyPolicy_WORKFLOW_RUN_CONCURRENCY_POLICY_PARALLEL
	default:
		return agentcomposev2.WorkflowRunConcurrencyPolicy_WORKFLOW_RUN_CONCURRENCY_POLICY_UNSPECIFIED
	}
}

func WorkflowFailurePolicyFromProto(value agentcomposev2.WorkflowNodeFailurePolicy) (workflows.NodeFailurePolicy, error) {
	switch value {
	case agentcomposev2.WorkflowNodeFailurePolicy_WORKFLOW_NODE_FAILURE_POLICY_UNSPECIFIED:
		return "", nil
	case agentcomposev2.WorkflowNodeFailurePolicy_WORKFLOW_NODE_FAILURE_POLICY_FAIL_WORKFLOW:
		return workflows.NodeFailurePolicyFailWorkflow, nil
	case agentcomposev2.WorkflowNodeFailurePolicy_WORKFLOW_NODE_FAILURE_POLICY_CONTINUE:
		return workflows.NodeFailurePolicyContinue, nil
	default:
		return "", fmt.Errorf("unsupported workflow failure policy %d", value)
	}
}

func WorkflowFailurePolicyToProto(value workflows.NodeFailurePolicy) agentcomposev2.WorkflowNodeFailurePolicy {
	switch value {
	case workflows.NodeFailurePolicyFailWorkflow:
		return agentcomposev2.WorkflowNodeFailurePolicy_WORKFLOW_NODE_FAILURE_POLICY_FAIL_WORKFLOW
	case workflows.NodeFailurePolicyContinue:
		return agentcomposev2.WorkflowNodeFailurePolicy_WORKFLOW_NODE_FAILURE_POLICY_CONTINUE
	default:
		return agentcomposev2.WorkflowNodeFailurePolicy_WORKFLOW_NODE_FAILURE_POLICY_UNSPECIFIED
	}
}

func WorkflowRunStatusFromProto(value agentcomposev2.WorkflowRunStatus) (workflows.RunStatus, error) {
	switch value {
	case agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_UNSPECIFIED:
		return "", nil
	case agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_QUEUED:
		return workflows.RunStatusQueued, nil
	case agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_RUNNING:
		return workflows.RunStatusRunning, nil
	case agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_CANCELING:
		return workflows.RunStatusCanceling, nil
	case agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_SUCCEEDED:
		return workflows.RunStatusSucceeded, nil
	case agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_FAILED:
		return workflows.RunStatusFailed, nil
	case agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_CANCELED:
		return workflows.RunStatusCanceled, nil
	default:
		return "", fmt.Errorf("unsupported workflow run status %d", value)
	}
}

func WorkflowRunStatusToProto(value workflows.RunStatus) agentcomposev2.WorkflowRunStatus {
	switch value {
	case workflows.RunStatusQueued:
		return agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_QUEUED
	case workflows.RunStatusRunning:
		return agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_RUNNING
	case workflows.RunStatusCanceling:
		return agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_CANCELING
	case workflows.RunStatusSucceeded:
		return agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_SUCCEEDED
	case workflows.RunStatusFailed:
		return agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_FAILED
	case workflows.RunStatusCanceled:
		return agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_CANCELED
	default:
		return agentcomposev2.WorkflowRunStatus_WORKFLOW_RUN_STATUS_UNSPECIFIED
	}
}

func WorkflowNodeStatusToProto(value workflows.NodeStatus) agentcomposev2.WorkflowNodeRunStatus {
	switch value {
	case workflows.NodeStatusBlocked:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_BLOCKED
	case workflows.NodeStatusReady:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_READY
	case workflows.NodeStatusRunning:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_RUNNING
	case workflows.NodeStatusRetryWait:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_RETRY_WAIT
	case workflows.NodeStatusSucceeded:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_SUCCEEDED
	case workflows.NodeStatusFailed:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_FAILED
	case workflows.NodeStatusSkipped:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_SKIPPED
	case workflows.NodeStatusCanceled:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_CANCELED
	default:
		return agentcomposev2.WorkflowNodeRunStatus_WORKFLOW_NODE_RUN_STATUS_UNSPECIFIED
	}
}

func WorkflowAttemptStatusToProto(value workflows.AttemptStatus) agentcomposev2.WorkflowNodeAttemptStatus {
	switch value {
	case workflows.AttemptStatusPending:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_PENDING
	case workflows.AttemptStatusRunning:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_RUNNING
	case workflows.AttemptStatusSucceeded:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_SUCCEEDED
	case workflows.AttemptStatusFailed:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_FAILED
	case workflows.AttemptStatusCanceled:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_CANCELED
	case workflows.AttemptStatusInterrupted:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_INTERRUPTED
	case workflows.AttemptStatusUnknown:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_UNKNOWN
	default:
		return agentcomposev2.WorkflowNodeAttemptStatus_WORKFLOW_NODE_ATTEMPT_STATUS_UNSPECIFIED
	}
}

func WorkflowRunEventTypeToProto(value workflows.RunEventType) agentcomposev2.WorkflowRunEventType {
	switch value {
	case workflows.RunEventRunQueued:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_RUN_QUEUED
	case workflows.RunEventRunStarted:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_RUN_STARTED
	case workflows.RunEventRunCancelRequested:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_RUN_CANCEL_REQUESTED
	case workflows.RunEventRunSucceeded:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_RUN_SUCCEEDED
	case workflows.RunEventRunFailed:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_RUN_FAILED
	case workflows.RunEventRunCanceled:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_RUN_CANCELED
	case workflows.RunEventNodeReady:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_READY
	case workflows.RunEventNodeStarted:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_STARTED
	case workflows.RunEventNodeRetryScheduled:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_RETRY_SCHEDULED
	case workflows.RunEventNodeSucceeded:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_SUCCEEDED
	case workflows.RunEventNodeFailed:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_FAILED
	case workflows.RunEventNodeSkipped:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_SKIPPED
	case workflows.RunEventNodeCanceled:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_CANCELED
	case workflows.RunEventAttemptInterrupted:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_ATTEMPT_INTERRUPTED
	case workflows.RunEventNodeOutput:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_OUTPUT
	case workflows.RunEventNodeLog:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_NODE_LOG
	default:
		return agentcomposev2.WorkflowRunEventType_WORKFLOW_RUN_EVENT_TYPE_UNSPECIFIED
	}
}

func workflowStructToJSON(value *structpb.Struct) (json.RawMessage, error) {
	if value == nil {
		return json.RawMessage(`{}`), nil
	}
	encoded, err := json.Marshal(value.AsMap())
	if err != nil {
		return nil, err
	}
	return json.RawMessage(encoded), nil
}

func workflowJSONToStruct(raw json.RawMessage) (*structpb.Struct, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return structpb.NewStruct(map[string]any{})
	}
	var value map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if value == nil {
		value = map[string]any{}
	}
	if err := ensureWorkflowJSONEOF(decoder); err != nil {
		return nil, err
	}
	return structpb.NewStruct(value)
}

func workflowJSONToValue(raw string) (*structpb.Value, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var value any
	decoder := json.NewDecoder(strings.NewReader(raw))
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if err := ensureWorkflowJSONEOF(decoder); err != nil {
		return nil, err
	}
	return structpb.NewValue(value)
}

func ensureWorkflowJSONEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err == nil {
		return fmt.Errorf("multiple JSON values are not allowed")
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func cloneWorkflowLabels(values map[string]string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	result := make(map[string]string, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}

func workflowUint64ToInt64(field string, value uint64) (int64, error) {
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("%s exceeds int64", field)
	}
	return int64(value), nil
}

func workflowInt64ToUint64(field string, value int64) (uint64, error) {
	if value < 0 {
		return 0, fmt.Errorf("%s cannot be negative", field)
	}
	return uint64(value), nil
}

func workflowInt64ToUint64Lossless(value int64) uint64 {
	if value <= 0 {
		return 0
	}
	return uint64(value)
}

func workflowIntToUint32(value int) uint32 {
	if value <= 0 {
		return 0
	}
	if uint64(value) > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(value)
}

func workflowDurationMs(startedAt, completedAt time.Time) int64 {
	if startedAt.IsZero() || completedAt.IsZero() || completedAt.Before(startedAt) {
		return 0
	}
	return completedAt.Sub(startedAt).Milliseconds()
}
