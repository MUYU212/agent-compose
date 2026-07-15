package adapters

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"mime"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"agent-compose/pkg/execution"
	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workflows"
)

func workflowCellArtifacts(sandbox *domain.Sandbox, cellID, executionID string, names map[string]string) []workflows.Artifact {
	if sandbox == nil || strings.TrimSpace(cellID) == "" {
		return nil
	}
	root := filepath.Join(execution.HostSandboxDir(sandbox), "state", "cells", cellID)
	artifacts := make([]workflows.Artifact, 0, len(names))
	orderedNames := make([]string, 0, len(names))
	for name := range names {
		orderedNames = append(orderedNames, name)
	}
	sort.Strings(orderedNames)
	for _, name := range orderedNames {
		relativePath := names[name]
		path := filepath.Join(root, relativePath)
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		artifact := workflows.Artifact{
			ID:        strings.Trim(strings.TrimSpace(executionID)+":"+name, ":"),
			Name:      name,
			MediaType: workflowArtifactMediaType(path),
			Path:      path,
			SizeBytes: info.Size(),
		}
		if digest, digestErr := workflowFileSHA256(path); digestErr == nil {
			artifact.SHA256 = digest
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts
}

func workflowArtifactsFromPaths(paths map[string]string, executionID string, truncated bool) []workflows.Artifact {
	artifacts := make([]workflows.Artifact, 0, len(paths))
	orderedNames := make([]string, 0, len(paths))
	for name := range paths {
		orderedNames = append(orderedNames, name)
	}
	sort.Strings(orderedNames)
	for _, name := range orderedNames {
		path := paths[name]
		path = strings.TrimSpace(path)
		if path == "" {
			continue
		}
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		artifact := workflows.Artifact{
			ID: strings.Trim(strings.TrimSpace(executionID)+":"+name, ":"), Name: name,
			MediaType: workflowArtifactMediaType(path), Path: path, SizeBytes: info.Size(), Truncated: truncated,
		}
		if digest, digestErr := workflowFileSHA256(path); digestErr == nil {
			artifact.SHA256 = digest
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts
}

func workflowFileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil)), nil
}

func workflowArtifactMediaType(path string) string {
	if mediaType := mime.TypeByExtension(filepath.Ext(path)); mediaType != "" {
		return mediaType
	}
	return "application/octet-stream"
}
