package api

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	"agent-compose/pkg/workflows"
	agentcomposev2 "agent-compose/proto/agentcompose/v2"
)

func TestWorkflowConnectJSONExamplesMatchPublicContract(t *testing.T) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller() did not return the test filename")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(filename), "..", "..", ".."))
	for _, name := range []string{"primary-agent-chain.json", "parallel-agents.json"} {
		t.Run(name, func(t *testing.T) {
			content, err := os.ReadFile(filepath.Join(root, "examples", "workflows", name))
			if err != nil {
				t.Fatalf("read example: %v", err)
			}
			var request agentcomposev2.CreateWorkflowRequest
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(content, &request); err != nil {
				t.Fatalf("decode Connect JSON request: %v", err)
			}
			spec, err := WorkflowSpecFromProto(request.GetSpec())
			if err != nil {
				t.Fatalf("convert public WorkflowSpec: %v", err)
			}
			validation := workflows.ValidateWorkflowSpec(spec)
			if !validation.Valid {
				t.Fatalf("example workflow is invalid: %#v", validation.Issues)
			}
		})
	}
}
