package workflows

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

const (
	// MaxInlineWorkflowJSONBytes is the hard boundary for workflow inputs and
	// outputs retained directly in SQLite. Larger values are represented by a
	// compact summary and persisted below DATA_ROOT/workflows/runs.
	MaxInlineWorkflowJSONBytes = 1 << 20

	// MaxInlineWorkflowOutputBytes is kept as a compatibility alias for callers
	// that used the original output-only boundary.
	MaxInlineWorkflowOutputBytes = MaxInlineWorkflowJSONBytes
)

type StoredJSONValue struct {
	JSON        string
	ArtifactRef string
	Artifact    *WorkflowArtifact
	Truncated   bool
}

type StoredNodeOutput struct {
	OutputJSON      string
	RawOutput       string
	ArtifactRef     string
	Artifacts       []WorkflowArtifact
	OutputTruncated bool
}

type ArtifactStore struct {
	root           string
	maxInlineBytes int
}

func NewArtifactStore(dataRoot string) (*ArtifactStore, error) {
	dataRoot = strings.TrimSpace(dataRoot)
	if dataRoot == "" {
		return nil, fmt.Errorf("workflow artifact data root is required")
	}
	root := filepath.Join(dataRoot, "workflows", "runs")
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, fmt.Errorf("create workflow artifact root: %w", err)
	}
	return &ArtifactStore{root: root, maxInlineBytes: MaxInlineWorkflowJSONBytes}, nil
}

func (s *ArtifactStore) Root() string {
	if s == nil {
		return ""
	}
	return s.root
}

func (s *ArtifactStore) RunDir(runID string) string {
	if s == nil {
		return ""
	}
	return filepath.Join(s.root, safeArtifactSegment(runID))
}

func (s *ArtifactStore) PersistRunInput(ctx context.Context, runID string, input any) (StoredJSONValue, error) {
	return s.persistJSONValue(ctx, filepath.Join(s.RunDir(runID), "run-input"), "input.json", input)
}

func (s *ArtifactStore) PersistNodeInput(ctx context.Context, runID, nodeID string, input any) (StoredJSONValue, error) {
	dir := filepath.Join(s.RunDir(runID), safeArtifactSegment(nodeID), "input")
	return s.persistJSONValue(ctx, dir, "input.json", input)
}

func (s *ArtifactStore) persistJSONValue(ctx context.Context, dir, name string, value any) (StoredJSONValue, error) {
	if s == nil || s.root == "" {
		return StoredJSONValue{}, fmt.Errorf("workflow artifact store is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return StoredJSONValue{}, err
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return StoredJSONValue{}, fmt.Errorf("encode workflow JSON value: %w", err)
	}
	if len(encoded) <= s.maxInlineBytes {
		return StoredJSONValue{JSON: string(encoded)}, nil
	}
	artifact, err := writeWorkflowArtifact(dir, contentAddressedArtifactName(name, encoded), "application/json", encoded)
	if err != nil {
		return StoredJSONValue{}, err
	}
	summary, err := workflowArtifactSummaryJSON(artifact)
	if err != nil {
		return StoredJSONValue{}, err
	}
	return StoredJSONValue{
		JSON:        summary,
		ArtifactRef: artifact.Path,
		Artifact:    &artifact,
		Truncated:   true,
	}, nil
}

func (s *ArtifactStore) LoadJSONValue(ctx context.Context, inlineJSON, artifactRef string) (any, error) {
	if strings.TrimSpace(artifactRef) != "" {
		return s.LoadNodeOutput(ctx, artifactRef)
	}
	return decodeWorkflowJSONValue(inlineJSON)
}

func (s *ArtifactStore) PersistNodeOutput(
	ctx context.Context,
	runID, nodeID, attemptID string,
	output any,
	rawOutput string,
	provided []Artifact,
) (StoredNodeOutput, error) {
	if s == nil || s.root == "" {
		return StoredNodeOutput{}, fmt.Errorf("workflow artifact store is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return StoredNodeOutput{}, err
	}
	encoded, err := json.Marshal(output)
	if err != nil {
		return StoredNodeOutput{}, fmt.Errorf("encode workflow node output: %w", err)
	}
	dir := filepath.Join(s.RunDir(runID), safeArtifactSegment(nodeID), safeArtifactSegment(attemptID))
	result := StoredNodeOutput{Artifacts: make([]WorkflowArtifact, 0, len(provided)+2)}
	for index, artifact := range provided {
		storedArtifact, copyErr := copyWorkflowArtifact(ctx, dir, index, artifact)
		if copyErr != nil {
			return StoredNodeOutput{}, copyErr
		}
		result.Artifacts = append(result.Artifacts, storedArtifact)
	}
	if len(encoded) <= s.maxInlineBytes {
		result.OutputJSON = string(encoded)
	} else {
		artifact, writeErr := writeWorkflowArtifact(dir, "output.json", "application/json", encoded)
		if writeErr != nil {
			return StoredNodeOutput{}, writeErr
		}
		result.ArtifactRef = artifact.Path
		result.Artifacts = append(result.Artifacts, artifact)
		result.OutputTruncated = true
		summary, marshalErr := workflowArtifactSummaryJSON(artifact)
		if marshalErr != nil {
			return StoredNodeOutput{}, marshalErr
		}
		result.OutputJSON = summary
	}
	if len(rawOutput) <= s.maxInlineBytes {
		result.RawOutput = rawOutput
	} else {
		artifact, writeErr := writeWorkflowArtifact(dir, "raw-output.txt", "text/plain; charset=utf-8", []byte(rawOutput))
		if writeErr != nil {
			return StoredNodeOutput{}, writeErr
		}
		result.Artifacts = append(result.Artifacts, artifact)
		result.RawOutput = truncateUTF8Bytes(rawOutput, s.maxInlineBytes)
		result.OutputTruncated = true
	}
	return result, nil
}

func workflowArtifactSummaryJSON(artifact WorkflowArtifact) (string, error) {
	summary, err := json.Marshal(map[string]any{
		"artifact_ref": artifact.Path,
		"media_type":   artifact.MediaType,
		"sha256":       artifact.SHA256,
		"size_bytes":   artifact.SizeBytes,
		"truncated":    true,
	})
	if err != nil {
		return "", fmt.Errorf("encode workflow artifact summary: %w", err)
	}
	return string(summary), nil
}

func (s *ArtifactStore) LoadNodeOutput(ctx context.Context, artifactRef string) (any, error) {
	if s == nil || s.root == "" {
		return nil, fmt.Errorf("workflow artifact store is unavailable")
	}
	artifactRef = strings.TrimSpace(artifactRef)
	if artifactRef == "" {
		return nil, fmt.Errorf("workflow output artifact reference is required")
	}
	absPath, err := filepath.Abs(artifactRef)
	if err != nil {
		return nil, err
	}
	root, err := filepath.Abs(s.root)
	if err != nil {
		return nil, err
	}
	relative, err := filepath.Rel(root, absPath)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("workflow output artifact is outside the configured root")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	content, err := os.ReadFile(absPath)
	if err != nil {
		return nil, fmt.Errorf("read workflow output artifact: %w", err)
	}
	var value any
	if err := json.Unmarshal(content, &value); err != nil {
		return nil, fmt.Errorf("decode workflow output artifact: %w", err)
	}
	return value, nil
}

func writeWorkflowArtifact(dir, name, mediaType string, content []byte) (WorkflowArtifact, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return WorkflowArtifact{}, fmt.Errorf("create workflow artifact directory: %w", err)
	}
	path := filepath.Join(dir, name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if errors.Is(err, os.ErrExist) {
		existing, readErr := os.ReadFile(path)
		if readErr != nil {
			return WorkflowArtifact{}, fmt.Errorf("read existing workflow artifact: %w", readErr)
		}
		if !bytes.Equal(existing, content) {
			return WorkflowArtifact{}, fmt.Errorf("workflow artifact %s already exists with different content", path)
		}
		return workflowArtifactForContent(path, name, mediaType, content), nil
	}
	if err != nil {
		return WorkflowArtifact{}, fmt.Errorf("create workflow artifact: %w", err)
	}
	_, writeErr := file.Write(content)
	closeErr := file.Close()
	if writeErr != nil {
		_ = os.Remove(path)
		return WorkflowArtifact{}, fmt.Errorf("write workflow artifact: %w", writeErr)
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return WorkflowArtifact{}, fmt.Errorf("close workflow artifact: %w", closeErr)
	}
	return workflowArtifactForContent(path, name, mediaType, content), nil
}

func workflowArtifactForContent(path, name, mediaType string, content []byte) WorkflowArtifact {
	digest := sha256.Sum256(content)
	return WorkflowArtifact{
		ID:        safeArtifactSegment(path),
		Name:      name,
		MediaType: mediaType,
		Path:      path,
		SizeBytes: int64(len(content)),
		SHA256:    "sha256:" + hex.EncodeToString(digest[:]),
	}
}

func contentAddressedArtifactName(name string, content []byte) string {
	extension := filepath.Ext(name)
	base := strings.TrimSuffix(name, extension)
	digest := sha256.Sum256(content)
	return fmt.Sprintf("%s-%s%s", base, hex.EncodeToString(digest[:8]), extension)
}

func copyWorkflowArtifact(ctx context.Context, dir string, index int, source Artifact) (WorkflowArtifact, error) {
	path := strings.TrimSpace(source.Path)
	if path == "" {
		return WorkflowArtifact{}, fmt.Errorf("workflow provided artifact %q has no path", source.Name)
	}
	input, err := os.Open(path)
	if err != nil {
		return WorkflowArtifact{}, fmt.Errorf("open workflow provided artifact %q: %w", source.Name, err)
	}
	defer func() { _ = input.Close() }()
	info, err := input.Stat()
	if err != nil {
		return WorkflowArtifact{}, fmt.Errorf("stat workflow provided artifact %q: %w", source.Name, err)
	}
	if !info.Mode().IsRegular() {
		return WorkflowArtifact{}, fmt.Errorf("workflow provided artifact %q is not a regular file", source.Name)
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return WorkflowArtifact{}, fmt.Errorf("create workflow artifact directory: %w", err)
	}
	name := safeArtifactFileName(source.Name)
	if name == "" {
		name = safeArtifactFileName(filepath.Base(path))
	}
	if name == "" {
		name = "artifact.bin"
	}
	name = fmt.Sprintf("provided-%03d-%s", index+1, name)
	destination := filepath.Join(dir, name)
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return WorkflowArtifact{}, fmt.Errorf("create workflow artifact copy %q: %w", source.Name, err)
	}
	hash := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(output, hash), &contextReader{ctx: ctx, reader: input})
	closeErr := output.Close()
	if copyErr != nil {
		_ = os.Remove(destination)
		return WorkflowArtifact{}, fmt.Errorf("copy workflow provided artifact %q: %w", source.Name, copyErr)
	}
	if closeErr != nil {
		_ = os.Remove(destination)
		return WorkflowArtifact{}, fmt.Errorf("close workflow artifact copy %q: %w", source.Name, closeErr)
	}
	return WorkflowArtifact{
		ID:        firstWorkflowArtifactID(source.ID, safeArtifactSegment(destination)),
		Name:      source.Name,
		MediaType: source.MediaType,
		Path:      destination,
		SizeBytes: written,
		SHA256:    "sha256:" + hex.EncodeToString(hash.Sum(nil)),
		Truncated: source.Truncated,
	}, nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(buffer []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(buffer)
}

func safeArtifactFileName(value string) string {
	value = filepath.Base(strings.TrimSpace(value))
	var builder strings.Builder
	for _, char := range value {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9', char == '.', char == '-', char == '_':
			builder.WriteRune(char)
		default:
			builder.WriteByte('_')
		}
	}
	return strings.Trim(builder.String(), ".")
}

func firstWorkflowArtifactID(value, fallback string) string {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return fallback
}

func safeArtifactSegment(value string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(value)))
	return hex.EncodeToString(digest[:12])
}

func truncateUTF8Bytes(value string, limit int) string {
	if limit <= 0 || len(value) <= limit {
		return value
	}
	value = value[:limit]
	for len(value) > 0 && !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}
