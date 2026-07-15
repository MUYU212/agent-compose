package workflows

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArtifactStorePersistsAndLoadsLargeOutput(t *testing.T) {
	store, err := NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore() error = %v", err)
	}
	large := map[string]any{"text": strings.Repeat("x", MaxInlineWorkflowOutputBytes+100)}
	stored, err := store.PersistNodeOutput(context.Background(), "run/../one", "node/one", "attempt/one", large, strings.Repeat("y", MaxInlineWorkflowOutputBytes+3), nil)
	if err != nil {
		t.Fatalf("PersistNodeOutput() error = %v", err)
	}
	if stored.ArtifactRef == "" || !stored.OutputTruncated || len(stored.OutputJSON) >= MaxInlineWorkflowOutputBytes || len(stored.RawOutput) > MaxInlineWorkflowOutputBytes {
		t.Fatalf("stored output = %#v", stored)
	}
	if _, err := os.Stat(stored.ArtifactRef); err != nil {
		t.Fatalf("output artifact stat error = %v", err)
	}
	loaded, err := store.LoadNodeOutput(context.Background(), stored.ArtifactRef)
	if err != nil {
		t.Fatalf("LoadNodeOutput() error = %v", err)
	}
	object, ok := loaded.(map[string]any)
	if !ok || object["text"] != large["text"] {
		t.Fatalf("loaded output = %#v", loaded)
	}
	if len(stored.Artifacts) != 2 {
		t.Fatalf("artifacts = %#v", stored.Artifacts)
	}
}

func TestArtifactStoreKeepsSmallOutputInlineAndProtectsRoot(t *testing.T) {
	store, err := NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore() error = %v", err)
	}
	stored, err := store.PersistNodeOutput(context.Background(), "run", "node", "attempt", map[string]any{"ok": true}, "done", nil)
	if err != nil {
		t.Fatalf("PersistNodeOutput() error = %v", err)
	}
	if stored.OutputJSON != `{"ok":true}` || stored.RawOutput != "done" || stored.ArtifactRef != "" {
		t.Fatalf("stored output = %#v", stored)
	}
	outside := t.TempDir() + "/outside.json"
	if err := os.WriteFile(outside, []byte(`{}`), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if _, err := store.LoadNodeOutput(context.Background(), outside); err == nil {
		t.Fatal("LoadNodeOutput(outside root) error = nil")
	}
}

func TestArtifactStorePersistsAndLoadsLargeInputs(t *testing.T) {
	store, err := NewArtifactStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewArtifactStore() error = %v", err)
	}
	large := map[string]any{"payload": strings.Repeat("i", MaxInlineWorkflowJSONBytes+64)}
	stored, err := store.PersistRunInput(context.Background(), "run-input", large)
	if err != nil {
		t.Fatalf("PersistRunInput() error = %v", err)
	}
	if !stored.Truncated || stored.ArtifactRef == "" || len(stored.JSON) > MaxInlineWorkflowJSONBytes {
		t.Fatalf("stored input = %#v", stored)
	}
	loaded, err := store.LoadJSONValue(context.Background(), stored.JSON, stored.ArtifactRef)
	if err != nil {
		t.Fatalf("LoadJSONValue() error = %v", err)
	}
	object, ok := loaded.(map[string]any)
	if !ok || object["payload"] != large["payload"] {
		t.Fatalf("loaded input = %#v", loaded)
	}
	other, err := store.PersistRunInput(context.Background(), "run-input", map[string]any{"payload": strings.Repeat("j", MaxInlineWorkflowJSONBytes+64)})
	if err != nil {
		t.Fatalf("PersistRunInput(other content) error = %v", err)
	}
	if other.ArtifactRef == stored.ArtifactRef {
		t.Fatalf("content-addressed input refs unexpectedly match: %q", other.ArtifactRef)
	}
	reloaded, err := store.LoadJSONValue(context.Background(), stored.JSON, stored.ArtifactRef)
	reloadedObject, reloadedOK := reloaded.(map[string]any)
	if err != nil || !reloadedOK || reloadedObject["payload"] != large["payload"] {
		t.Fatalf("original input was overwritten: value=%#v error=%v", reloaded, err)
	}

	small, err := store.PersistNodeInput(context.Background(), "run-input", "node-input", map[string]any{"ok": true})
	if err != nil {
		t.Fatalf("PersistNodeInput() error = %v", err)
	}
	if small.JSON != `{"ok":true}` || small.ArtifactRef != "" || small.Truncated {
		t.Fatalf("small input = %#v", small)
	}
}

func TestArtifactStoreCopiesProvidedArtifactsIntoRunDirectory(t *testing.T) {
	dataRoot := t.TempDir()
	store, err := NewArtifactStore(dataRoot)
	if err != nil {
		t.Fatalf("NewArtifactStore() error = %v", err)
	}
	sourceRoot := t.TempDir()
	source := filepath.Join(sourceRoot, "stdout.txt")
	content := strings.Repeat("full-command-output", 128)
	if err := os.WriteFile(source, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	stored, err := store.PersistNodeOutput(context.Background(), "run-copy", "command", "attempt", map[string]any{"ok": true}, "", []Artifact{{
		ID: "stdout", Name: "../stdout.txt", MediaType: "text/plain", Path: source,
	}})
	if err != nil {
		t.Fatalf("PersistNodeOutput() error = %v", err)
	}
	if len(stored.Artifacts) != 1 {
		t.Fatalf("artifacts = %#v", stored.Artifacts)
	}
	copied := stored.Artifacts[0]
	if !strings.HasPrefix(copied.Path, store.RunDir("run-copy")+string(filepath.Separator)) || copied.Path == source {
		t.Fatalf("copied path = %q, run dir = %q", copied.Path, store.RunDir("run-copy"))
	}
	got, err := os.ReadFile(copied.Path)
	if err != nil || string(got) != content {
		t.Fatalf("copied artifact content length=%d error=%v", len(got), err)
	}
}
