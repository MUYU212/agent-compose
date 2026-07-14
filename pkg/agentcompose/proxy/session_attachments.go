package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"

	appconfig "agent-compose/pkg/config"
	domain "agent-compose/pkg/model"
	"agent-compose/pkg/workspaces"
)

const sessionAttachmentDirectory = ".agent-compose/attachments"

type SessionAttachmentStore interface {
	GetSandbox(context.Context, string) (*domain.Sandbox, error)
}

type SessionAttachmentOptions struct {
	UploadLimitBytes   int64
	GuestWorkspacePath string
	Store              SessionAttachmentStore
}

type SessionAttachment struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Size         int64  `json:"size"`
	ContentType  string `json:"content_type"`
	SHA256       string `json:"sha256"`
	RelativePath string `json:"relative_path"`
	GuestPath    string `json:"guest_path"`
}

type SessionAttachmentResponse struct {
	SessionID  string            `json:"session_id"`
	Attachment SessionAttachment `json:"attachment"`
}

func RegisterSessionAttachmentRoutes(app *echo.Echo, opts SessionAttachmentOptions) {
	app.POST("/api/agent-compose/sessions/:sessionID/attachments", func(c echo.Context) error {
		if opts.Store == nil {
			return echo.NewHTTPError(http.StatusInternalServerError, "session attachment store is unavailable")
		}
		limit := opts.UploadLimitBytes
		if limit <= 0 {
			limit = appconfig.DefaultWorkspaceUploadLimitBytes
		}
		if c.Request().ContentLength > limit {
			return echo.NewHTTPError(http.StatusRequestEntityTooLarge, "session attachment exceeds configured limit")
		}
		c.Request().Body = http.MaxBytesReader(c.Response(), c.Request().Body, limit)

		sessionID := strings.TrimSpace(c.Param("sessionID"))
		session, err := opts.Store.GetSandbox(c.Request().Context(), sessionID)
		if err != nil {
			return ToSessionAttachmentHTTPError(err)
		}
		if session.Summary.VMStatus != domain.VMStatusRunning {
			return echo.NewHTTPError(http.StatusConflict, "session must be running to upload attachments")
		}
		workspaceRoot, err := openSessionWorkspaceRoot(session)
		if err != nil {
			return ToSessionAttachmentHTTPError(err)
		}
		defer func() { _ = workspaceRoot.Close() }()

		fileHeader, err := c.FormFile("file")
		if err != nil {
			if IsHTTPRequestBodyTooLarge(err) {
				return echo.NewHTTPError(http.StatusRequestEntityTooLarge, "session attachment exceeds configured limit")
			}
			return echo.NewHTTPError(http.StatusBadRequest, "missing form file \"file\"")
		}
		if fileHeader.Size > limit {
			return echo.NewHTTPError(http.StatusRequestEntityTooLarge, "session attachment exceeds configured limit")
		}
		attachment, err := storeSessionAttachment(fileHeader, workspaceRoot, opts.GuestWorkspacePath)
		if err != nil {
			return ToSessionAttachmentHTTPError(err)
		}
		return c.JSON(http.StatusCreated, SessionAttachmentResponse{SessionID: session.Summary.ID, Attachment: attachment})
	})
	app.DELETE("/api/agent-compose/sessions/:sessionID/attachments/:attachmentID", func(c echo.Context) error {
		if opts.Store == nil {
			return echo.NewHTTPError(http.StatusInternalServerError, "session attachment store is unavailable")
		}
		session, err := opts.Store.GetSandbox(c.Request().Context(), strings.TrimSpace(c.Param("sessionID")))
		if err != nil {
			return ToSessionAttachmentHTTPError(err)
		}
		workspaceRoot, err := openSessionWorkspaceRoot(session)
		if err != nil {
			return ToSessionAttachmentHTTPError(err)
		}
		defer func() { _ = workspaceRoot.Close() }()
		if err := removeSessionAttachment(workspaceRoot, c.Param("attachmentID")); err != nil {
			return ToSessionAttachmentHTTPError(err)
		}
		return c.NoContent(http.StatusNoContent)
	})
}

func openSessionWorkspaceRoot(session *domain.Sandbox) (*os.Root, error) {
	if session == nil {
		return nil, domain.ClassifyError(domain.ErrNotFound, "session not found", nil)
	}
	workspacePath := strings.TrimSpace(session.Summary.WorkspacePath)
	if workspacePath == "" {
		return nil, domain.ClassifyError(domain.ErrFailedPrecondition, "session workspace path is unavailable", nil)
	}
	absPath, err := filepath.Abs(workspacePath)
	if err != nil {
		return nil, fmt.Errorf("resolve session workspace path: %w", err)
	}
	info, err := os.Lstat(absPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, domain.ClassifyError(domain.ErrFailedPrecondition, "session workspace does not exist", err)
		}
		return nil, fmt.Errorf("stat session workspace: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, domain.ClassifyError(domain.ErrFailedPrecondition, "session workspace must not be a symlink", nil)
	}
	if !info.IsDir() {
		return nil, domain.ClassifyError(domain.ErrFailedPrecondition, "session workspace must be a directory", nil)
	}
	root, err := os.OpenRoot(absPath)
	if err != nil {
		return nil, fmt.Errorf("open session workspace: %w", err)
	}
	return root, nil
}

func storeSessionAttachment(fileHeader *multipart.FileHeader, workspaceRoot *os.Root, guestWorkspacePath string) (SessionAttachment, error) {
	if fileHeader == nil {
		return SessionAttachment{}, domain.ClassifyError(domain.ErrRequired, "attachment file is required", nil)
	}
	if workspaceRoot == nil {
		return SessionAttachment{}, domain.ClassifyError(domain.ErrFailedPrecondition, "session workspace is unavailable", nil)
	}
	name, err := cleanSessionAttachmentName(fileHeader.Filename)
	if err != nil {
		return SessionAttachment{}, err
	}
	for _, directory := range []string{".agent-compose", sessionAttachmentDirectory} {
		if err := workspaces.EnsureRootDir(workspaceRoot, directory); err != nil {
			return SessionAttachment{}, fmt.Errorf("prepare session attachment directory: %w", err)
		}
	}

	uploadID := uuid.NewString()
	relDirectory := path.Join(sessionAttachmentDirectory, uploadID)
	if err := workspaceRoot.Mkdir(relDirectory, 0o755); err != nil {
		return SessionAttachment{}, fmt.Errorf("create session attachment directory: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = workspaceRoot.RemoveAll(relDirectory)
		}
	}()

	src, err := fileHeader.Open()
	if err != nil {
		return SessionAttachment{}, fmt.Errorf("open session attachment upload: %w", err)
	}
	defer func() { _ = src.Close() }()
	tempPath := path.Join(relDirectory, ".upload")
	dst, err := workspaceRoot.OpenFile(tempPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return SessionAttachment{}, fmt.Errorf("create session attachment temporary file: %w", err)
	}
	hasher := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(dst, hasher), src)
	closeErr := dst.Close()
	if copyErr != nil {
		return SessionAttachment{}, fmt.Errorf("write session attachment: %w", copyErr)
	}
	if closeErr != nil {
		return SessionAttachment{}, fmt.Errorf("close session attachment: %w", closeErr)
	}
	if fileHeader.Size >= 0 && written != fileHeader.Size {
		return SessionAttachment{}, fmt.Errorf("session attachment size mismatch: wrote %d bytes, expected %d", written, fileHeader.Size)
	}

	relPath := path.Join(relDirectory, name)
	if err := workspaceRoot.Rename(tempPath, relPath); err != nil {
		return SessionAttachment{}, fmt.Errorf("commit session attachment: %w", err)
	}
	committed = true
	guestRoot := strings.TrimSpace(guestWorkspacePath)
	if guestRoot == "" {
		guestRoot = "/workspace"
	}
	return SessionAttachment{
		ID:           uploadID,
		Name:         name,
		Size:         written,
		ContentType:  strings.TrimSpace(fileHeader.Header.Get(echo.HeaderContentType)),
		SHA256:       hex.EncodeToString(hasher.Sum(nil)),
		RelativePath: relPath,
		GuestPath:    path.Join(guestRoot, relPath),
	}, nil
}

func cleanSessionAttachmentName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || name == "." || name == ".." {
		return "", domain.ClassifyError(domain.ErrInvalidArgument, "attachment filename is invalid", nil)
	}
	if !utf8.ValidString(name) || len(name) > 255 || strings.ContainsAny(name, `/\`) {
		return "", domain.ClassifyError(domain.ErrInvalidArgument, "attachment filename is invalid", nil)
	}
	for _, character := range name {
		if character == 0 || unicode.IsControl(character) {
			return "", domain.ClassifyError(domain.ErrInvalidArgument, "attachment filename is invalid", nil)
		}
	}
	return name, nil
}

func removeSessionAttachment(workspaceRoot *os.Root, rawAttachmentID string) error {
	if workspaceRoot == nil {
		return domain.ClassifyError(domain.ErrFailedPrecondition, "session workspace is unavailable", nil)
	}
	attachmentID := strings.TrimSpace(rawAttachmentID)
	parsedID, err := uuid.Parse(attachmentID)
	if err != nil || parsedID.String() != attachmentID {
		return domain.ClassifyError(domain.ErrInvalidArgument, "attachment id is invalid", err)
	}
	for _, directory := range []string{".agent-compose", sessionAttachmentDirectory} {
		info, err := workspaceRoot.Lstat(directory)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("stat session attachment directory: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return domain.ClassifyError(domain.ErrFailedPrecondition, "session attachment directory is invalid", nil)
		}
	}
	if err := workspaceRoot.RemoveAll(path.Join(sessionAttachmentDirectory, attachmentID)); err != nil {
		return fmt.Errorf("remove session attachment: %w", err)
	}
	return nil
}

func ToSessionAttachmentHTTPError(err error) error {
	if err == nil {
		return nil
	}
	message := err.Error()
	switch {
	case IsHTTPRequestBodyTooLarge(err), errors.Is(err, domain.ErrBodyTooLarge):
		return echo.NewHTTPError(http.StatusRequestEntityTooLarge, message)
	case os.IsNotExist(err), errors.Is(err, domain.ErrNotFound):
		return echo.NewHTTPError(http.StatusNotFound, message)
	case errors.Is(err, domain.ErrInvalidArgument), errors.Is(err, domain.ErrRequired):
		return echo.NewHTTPError(http.StatusBadRequest, message)
	case errors.Is(err, domain.ErrFailedPrecondition):
		return echo.NewHTTPError(http.StatusConflict, message)
	default:
		return echo.NewHTTPError(http.StatusInternalServerError, message)
	}
}
