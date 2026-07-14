package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"

	domain "agent-compose/pkg/model"
)

type sessionAttachmentStoreFunc func(context.Context, string) (*domain.Sandbox, error)

func (f sessionAttachmentStoreFunc) GetSandbox(ctx context.Context, sessionID string) (*domain.Sandbox, error) {
	return f(ctx, sessionID)
}

func TestIntegrationSessionAttachmentRouteStoresUniqueFiles(t *testing.T) {
	workspaceRoot := t.TempDir()
	session := &domain.Sandbox{Summary: domain.SandboxSummary{
		ID:            "session-1",
		VMStatus:      domain.VMStatusRunning,
		WorkspacePath: workspaceRoot,
	}}
	app := echo.New()
	RegisterSessionAttachmentRoutes(app, SessionAttachmentOptions{
		UploadLimitBytes:   1 << 20,
		GuestWorkspacePath: "/custom-workspace",
		Store: sessionAttachmentStoreFunc(func(_ context.Context, sessionID string) (*domain.Sandbox, error) {
			if sessionID != session.Summary.ID {
				return nil, domain.ResourceError(domain.ErrNotFound, "session", sessionID, "session not found", nil)
			}
			return session, nil
		}),
	})

	first := uploadSessionAttachment(t, app, session.Summary.ID, "报告.txt", []byte("first"))
	second := uploadSessionAttachment(t, app, session.Summary.ID, "报告.txt", []byte("second"))
	empty := uploadSessionAttachment(t, app, session.Summary.ID, "empty.bin", nil)
	if first.SessionID != session.Summary.ID || first.Attachment.ID == "" {
		t.Fatalf("first response = %#v", first)
	}
	if first.Attachment.Name != "报告.txt" || first.Attachment.Size != int64(len("first")) {
		t.Fatalf("first attachment = %#v", first.Attachment)
	}
	if first.Attachment.RelativePath == second.Attachment.RelativePath {
		t.Fatalf("same-name uploads reused path %q", first.Attachment.RelativePath)
	}
	if !strings.HasPrefix(first.Attachment.RelativePath, sessionAttachmentDirectory+"/") {
		t.Fatalf("relative path = %q", first.Attachment.RelativePath)
	}
	if first.Attachment.GuestPath != "/custom-workspace/"+first.Attachment.RelativePath {
		t.Fatalf("guest path = %q", first.Attachment.GuestPath)
	}
	wantHash := sha256.Sum256([]byte("first"))
	if first.Attachment.SHA256 != hex.EncodeToString(wantHash[:]) {
		t.Fatalf("sha256 = %q", first.Attachment.SHA256)
	}
	assertSessionAttachmentContent(t, workspaceRoot, first.Attachment.RelativePath, "first")
	assertSessionAttachmentContent(t, workspaceRoot, second.Attachment.RelativePath, "second")
	if empty.Attachment.Size != 0 {
		t.Fatalf("empty attachment size = %d", empty.Attachment.Size)
	}
	assertSessionAttachmentContent(t, workspaceRoot, empty.Attachment.RelativePath, "")
	if _, err := os.Stat(filepath.Join(workspaceRoot, filepath.FromSlash(filepath.Dir(first.Attachment.RelativePath)), ".upload")); !os.IsNotExist(err) {
		t.Fatalf("temporary upload remains: %v", err)
	}
	deleteSessionAttachment(t, app, session.Summary.ID, second.Attachment.ID, http.StatusNoContent)
	if _, err := os.Stat(filepath.Join(workspaceRoot, filepath.FromSlash(second.Attachment.RelativePath))); !os.IsNotExist(err) {
		t.Fatalf("removed attachment still exists: %v", err)
	}
	assertSessionAttachmentContent(t, workspaceRoot, first.Attachment.RelativePath, "first")
	deleteSessionAttachment(t, app, session.Summary.ID, second.Attachment.ID, http.StatusNoContent)
}

func TestIntegrationSessionAttachmentRouteRejectsUnavailableSessionsAndInvalidRequests(t *testing.T) {
	workspaceRoot := t.TempDir()
	newApp := func(store SessionAttachmentStore, limit int64) *echo.Echo {
		app := echo.New()
		RegisterSessionAttachmentRoutes(app, SessionAttachmentOptions{UploadLimitBytes: limit, Store: store})
		return app
	}

	t.Run("not found", func(t *testing.T) {
		app := newApp(sessionAttachmentStoreFunc(func(context.Context, string) (*domain.Sandbox, error) {
			return nil, domain.ResourceError(domain.ErrNotFound, "session", "missing", "session not found", nil)
		}), 1<<20)
		req := httptest.NewRequest(http.MethodPost, "/api/agent-compose/sessions/missing/attachments", strings.NewReader(""))
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("stopped", func(t *testing.T) {
		app := newApp(sessionAttachmentStoreFunc(func(context.Context, string) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "stopped", VMStatus: domain.VMStatusStopped, WorkspacePath: workspaceRoot}}, nil
		}), 1<<20)
		req := httptest.NewRequest(http.MethodPost, "/api/agent-compose/sessions/stopped/attachments", strings.NewReader(""))
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("missing file", func(t *testing.T) {
		app := newApp(sessionAttachmentStoreFunc(func(context.Context, string) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "running", VMStatus: domain.VMStatusRunning, WorkspacePath: workspaceRoot}}, nil
		}), 1<<20)
		req := httptest.NewRequest(http.MethodPost, "/api/agent-compose/sessions/running/attachments", strings.NewReader(""))
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("body too large", func(t *testing.T) {
		app := newApp(sessionAttachmentStoreFunc(func(context.Context, string) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "running", VMStatus: domain.VMStatusRunning, WorkspacePath: workspaceRoot}}, nil
		}), 16)
		req := httptest.NewRequest(http.MethodPost, "/api/agent-compose/sessions/running/attachments", strings.NewReader(strings.Repeat("x", 17)))
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("chunked multipart body too large", func(t *testing.T) {
		app := newApp(sessionAttachmentStoreFunc(func(context.Context, string) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "running", VMStatus: domain.VMStatusRunning, WorkspacePath: workspaceRoot}}, nil
		}), 64)
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		part, err := writer.CreateFormFile("file", "large.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write([]byte(strings.Repeat("x", 128))); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/agent-compose/sessions/running/attachments", &body)
		req.ContentLength = -1
		req.Header.Set(echo.HeaderContentType, writer.FormDataContentType())
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("workspace symlink", func(t *testing.T) {
		realWorkspace := t.TempDir()
		linkedWorkspace := filepath.Join(t.TempDir(), "workspace")
		if err := os.Symlink(realWorkspace, linkedWorkspace); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		app := newApp(sessionAttachmentStoreFunc(func(context.Context, string) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "running", VMStatus: domain.VMStatusRunning, WorkspacePath: linkedWorkspace}}, nil
		}), 1<<20)
		req := httptest.NewRequest(http.MethodPost, "/api/agent-compose/sessions/running/attachments", strings.NewReader(""))
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("invalid attachment id", func(t *testing.T) {
		app := newApp(sessionAttachmentStoreFunc(func(context.Context, string) (*domain.Sandbox, error) {
			return &domain.Sandbox{Summary: domain.SandboxSummary{ID: "running", VMStatus: domain.VMStatusRunning, WorkspacePath: workspaceRoot}}, nil
		}), 1<<20)
		deleteSessionAttachment(t, app, "running", "not-a-uuid", http.StatusBadRequest)
	})
}

func TestCleanSessionAttachmentName(t *testing.T) {
	for _, valid := range []string{"file.txt", "报告 2026.pdf", ".env"} {
		if got, err := cleanSessionAttachmentName(valid); err != nil || got != valid {
			t.Fatalf("cleanSessionAttachmentName(%q) = %q, %v", valid, got, err)
		}
	}
	for _, invalid := range []string{"", ".", "..", "../file", `dir\file`, "bad\x00name", "bad\nname", strings.Repeat("a", 256)} {
		if _, err := cleanSessionAttachmentName(invalid); err == nil {
			t.Fatalf("cleanSessionAttachmentName(%q) unexpectedly succeeded", invalid)
		}
	}
}

func TestSessionAttachmentHTTPErrorMapping(t *testing.T) {
	if ToSessionAttachmentHTTPError(nil) != nil {
		t.Fatal("nil error should remain nil")
	}
	for _, item := range []struct {
		err  error
		code int
	}{
		{domain.ErrNotFound, http.StatusNotFound},
		{domain.ErrInvalidArgument, http.StatusBadRequest},
		{domain.ErrRequired, http.StatusBadRequest},
		{domain.ErrFailedPrecondition, http.StatusConflict},
		{domain.ErrBodyTooLarge, http.StatusRequestEntityTooLarge},
		{errors.New("boom"), http.StatusInternalServerError},
	} {
		httpErr, ok := ToSessionAttachmentHTTPError(item.err).(*echo.HTTPError)
		if !ok || httpErr.Code != item.code {
			t.Fatalf("ToSessionAttachmentHTTPError(%v) = %#v", item.err, httpErr)
		}
	}
}

func uploadSessionAttachment(t *testing.T, app *echo.Echo, sessionID, filename string, content []byte) SessionAttachmentResponse {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", filename)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/agent-compose/sessions/"+sessionID+"/attachments", &body)
	req.Header.Set(echo.HeaderContentType, writer.FormDataContentType())
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("upload status=%d body=%s", rec.Code, rec.Body.String())
	}
	var response SessionAttachmentResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode upload response: %v", err)
	}
	return response
}

func assertSessionAttachmentContent(t *testing.T, workspaceRoot, relPath, want string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(workspaceRoot, filepath.FromSlash(relPath)))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != want {
		t.Fatalf("attachment content = %q, want %q", string(data), want)
	}
}

func deleteSessionAttachment(t *testing.T, app *echo.Echo, sessionID, attachmentID string, wantStatus int) {
	t.Helper()
	req := httptest.NewRequest(http.MethodDelete, "/api/agent-compose/sessions/"+sessionID+"/attachments/"+attachmentID, nil)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if rec.Code != wantStatus {
		t.Fatalf("delete status=%d body=%s", rec.Code, rec.Body.String())
	}
}
