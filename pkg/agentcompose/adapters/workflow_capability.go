package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"agent-compose/pkg/capabilities"
	"agent-compose/pkg/capability"
	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workflows"
)

const workflowCapabilityResponseLimit = int64(64 << 20)

type WorkflowCapabilityGatewayStore interface {
	GetCapabilityGateway(context.Context) (domain.CapabilityGatewaySettings, error)
}

// WorkflowCapabilityActionProvider invokes Connect JSON endpoints advertised
// by the existing OctoBus capability catalog. One instance may be registered
// under multiple capset IDs in ActionRegistry.
type WorkflowCapabilityActionProvider struct {
	Capabilities capabilities.Provider
	Gateway      WorkflowCapabilityGatewayStore
	HTTPClient   *http.Client
}

func NewWorkflowCapabilityActionProvider(provider capabilities.Provider, gateway WorkflowCapabilityGatewayStore, client *http.Client) *WorkflowCapabilityActionProvider {
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return &WorkflowCapabilityActionProvider{Capabilities: provider, Gateway: gateway, HTTPClient: client}
}

// RegisterWorkflowCapabilityActionProviders registers the bridge under every
// currently enabled capset ID. Capability configuration remains dynamically
// resolved per execution; adding a new capset requires registering it (normally
// on daemon restart) before a workflow can reference its ID.
func RegisterWorkflowCapabilityActionProviders(ctx context.Context, registry *workflows.ActionRegistry, provider *WorkflowCapabilityActionProvider) error {
	if registry == nil || provider == nil || provider.Capabilities == nil {
		return fmt.Errorf("workflow capability action registry and provider are required")
	}
	capsets, err := provider.Capabilities.ListCapsets(ctx)
	if err != nil {
		return err
	}
	for _, capset := range capsets {
		if !capset.Enabled || strings.TrimSpace(capset.ID) == "" {
			continue
		}
		if err := registry.Register(capset.ID, provider); err != nil {
			return err
		}
	}
	return nil
}

func (p *WorkflowCapabilityActionProvider) ExecuteAction(ctx context.Context, request workflows.ActionRequest) (any, error) {
	if p == nil || p.Capabilities == nil || p.Gateway == nil || p.HTTPClient == nil {
		return nil, fmt.Errorf("workflow capability action provider is not configured")
	}
	capsetID := strings.TrimSpace(request.Provider)
	operation := strings.TrimSpace(request.Action)
	if capsetID == "" || operation == "" {
		return nil, fmt.Errorf("workflow capability action requires capset id and operation")
	}
	catalog, err := p.Capabilities.Catalog(ctx, capsetID)
	if err != nil {
		return nil, err
	}
	method, endpoint, err := workflowCapabilityConnectEndpoint(catalog, operation)
	if err != nil {
		return nil, err
	}
	settings, err := p.Gateway.GetCapabilityGateway(ctx)
	if err != nil {
		return nil, err
	}
	endpointURL, err := workflowCapabilityEndpointURL(settings.Addr, endpoint.Endpoint)
	if err != nil {
		return nil, err
	}
	body := request.Input
	if body == nil {
		body = map[string]any{}
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("encode workflow capability request: %w", err)
	}
	httpMethod := strings.ToUpper(strings.TrimSpace(endpoint.HTTPMethod))
	if httpMethod == "" {
		httpMethod = http.MethodPost
	}
	httpRequest, err := http.NewRequestWithContext(ctx, httpMethod, endpointURL, bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	httpRequest.Header.Set("Content-Type", workflowCapabilityContentType(endpoint.ContentTypes))
	httpRequest.Header.Set("Accept", "application/json")
	httpRequest.Header.Set("Connect-Protocol-Version", "1")
	httpRequest.Header.Set("X-Octobus-Capset", capsetID)
	if method.InstanceID != "" {
		httpRequest.Header.Set("X-Octobus-Instance", method.InstanceID)
	}
	if token := strings.TrimSpace(settings.Token); token != "" {
		httpRequest.Header.Set("Authorization", "Bearer "+token)
	}
	if request.IdempotencyKey != "" {
		httpRequest.Header.Set("Idempotency-Key", request.IdempotencyKey)
	}
	if request.ExecutionID != "" {
		httpRequest.Header.Set("X-Agent-Compose-Execution-ID", request.ExecutionID)
	}
	response, err := p.HTTPClient.Do(httpRequest)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, workflowCapabilityResponseLimit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(responseBody)) > workflowCapabilityResponseLimit {
		return nil, fmt.Errorf("workflow capability response exceeds %d bytes", workflowCapabilityResponseLimit)
	}
	var output any
	if len(bytes.TrimSpace(responseBody)) == 0 {
		output = map[string]any{"status": response.StatusCode}
	} else if err := json.Unmarshal(responseBody, &output); err != nil {
		output = string(responseBody)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return output, fmt.Errorf("workflow capability %s returned %s", operation, response.Status)
	}
	return output, nil
}

func workflowCapabilityConnectEndpoint(catalog capability.Catalog, operation string) (capability.Method, capability.Endpoint, error) {
	operation = strings.TrimSpace(operation)
	var matches []struct {
		method   capability.Method
		endpoint capability.Endpoint
	}
	methodMatchedWithoutConnect := false
	for _, method := range catalog.Methods {
		methodMatch := workflowCapabilityOperationMatches(operation, method.MethodFullName, "", "")
		for _, endpoint := range method.Endpoints {
			if !workflowCapabilityOperationMatches(operation, method.MethodFullName, endpoint.Procedure, endpoint.ToolName) {
				continue
			}
			if endpoint.Protocol != capability.ProtocolConnect || strings.TrimSpace(endpoint.Endpoint) == "" {
				methodMatchedWithoutConnect = true
				continue
			}
			matches = append(matches, struct {
				method   capability.Method
				endpoint capability.Endpoint
			}{method: method, endpoint: endpoint})
		}
		if methodMatch && len(method.Endpoints) == 0 {
			methodMatchedWithoutConnect = true
		}
	}
	if len(matches) == 1 {
		return matches[0].method, matches[0].endpoint, nil
	}
	if len(matches) > 1 {
		return capability.Method{}, capability.Endpoint{}, fmt.Errorf("workflow capability operation %q is ambiguous in capset %s", operation, catalog.CapsetID)
	}
	if methodMatchedWithoutConnect {
		return capability.Method{}, capability.Endpoint{}, fmt.Errorf("workflow capability operation %q has no Connect JSON endpoint", operation)
	}
	return capability.Method{}, capability.Endpoint{}, domain.ResourceError(domain.ErrNotFound, "capability operation", operation, "capability operation not found", nil)
}

func workflowCapabilityOperationMatches(operation, methodFullName, procedure, toolName string) bool {
	operation = strings.Trim(strings.TrimSpace(operation), "/")
	for _, candidate := range []string{methodFullName, procedure, toolName} {
		candidate = strings.Trim(strings.TrimSpace(candidate), "/")
		if candidate != "" && candidate == operation {
			return true
		}
	}
	return false
}

func workflowCapabilityEndpointURL(baseAddress, endpoint string) (string, error) {
	endpoint = strings.TrimSpace(endpoint)
	baseAddress = strings.TrimRight(strings.TrimSpace(baseAddress), "/")
	if baseAddress == "" {
		return "", fmt.Errorf("capability gateway is not configured")
	}
	if !strings.Contains(baseAddress, "://") {
		baseAddress = "http://" + baseAddress
	}
	base, err := url.Parse(baseAddress + "/")
	if err != nil {
		return "", err
	}
	if parsed, parseErr := url.Parse(endpoint); parseErr == nil && parsed.IsAbs() {
		if !strings.EqualFold(parsed.Scheme, base.Scheme) || !strings.EqualFold(parsed.Host, base.Host) {
			return "", fmt.Errorf("capability endpoint must use the configured gateway origin")
		}
		return parsed.String(), nil
	}
	reference, err := url.Parse(strings.TrimLeft(endpoint, "/"))
	if err != nil {
		return "", err
	}
	return base.ResolveReference(reference).String(), nil
}

func workflowCapabilityContentType(contentTypes []string) string {
	for _, contentType := range contentTypes {
		if strings.EqualFold(strings.TrimSpace(contentType), "application/json") {
			return "application/json"
		}
	}
	return "application/json"
}

var _ workflows.ActionProvider = (*WorkflowCapabilityActionProvider)(nil)
