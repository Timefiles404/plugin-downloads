package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"connectrpc.com/connect"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
)

func rejectIfSymlink(path string) error {
	lst, err := os.Lstat(path)
	if err != nil {
		return nil
	}
	if lst.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink target %q", filepath.Base(path))
	}
	return nil
}

// resolveContainedDownloadPath confines all peer-to-peer `builtin.downloads` reads and writes strictly within `DownloadDir`,
// verifying both lexical containment AND real `filepath.EvalSymlinks` ancestor containment so symlinked subdirectories cannot escape.
func (h *Handler) resolveContainedDownloadPath(rawPath string, allowMissingLeaf bool) (string, error) {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return "", errors.New("path is required")
	}
	for _, seg := range strings.Split(strings.ReplaceAll(trimmed, "\\", "/"), "/") {
		if seg == ".." {
			return "", errors.New("path must not contain parent traversal '..'")
		}
	}
	st, _ := h.store.Get()
	baseDir := filepath.Clean(st.DownloadDir)
	if baseDir == "" {
		return "", errors.New("download_dir is unconfigured")
	}
	_ = os.MkdirAll(baseDir, 0o755)

	var candidate string
	if filepath.IsAbs(trimmed) {
		candidate = filepath.Clean(trimmed)
	} else {
		candidate = filepath.Clean(filepath.Join(baseDir, trimmed))
	}

	rel, err := filepath.Rel(baseDir, candidate)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("peer file path escapes configured download_dir")
	}

	realBase, err := filepath.EvalSymlinks(baseDir)
	if err != nil {
		return "", fmt.Errorf("resolve download_dir symlinks: %w", err)
	}
	realBase = filepath.Clean(realBase)

	// Walk up `candidate` to the deepest existing ancestor and verify its evaluated real path stays inside `realBase`.
	probe := candidate
	if allowMissingLeaf {
		for probe != baseDir {
			if _, statErr := os.Lstat(probe); statErr == nil {
				break
			}
			parent := filepath.Dir(probe)
			if parent == probe {
				break
			}
			probe = parent
		}
	}
	if err := rejectIfSymlink(candidate); err != nil {
		return "", err
	}
	realProbe, err := filepath.EvalSymlinks(probe)
	if err != nil {
		if !allowMissingLeaf {
			return "", err
		}
		return "", errors.New("unable to verify destination directory containment")
	}
	realProbe = filepath.Clean(realProbe)
	relReal, err := filepath.Rel(realBase, realProbe)
	if err != nil || relReal == ".." || strings.HasPrefix(relReal, ".."+string(filepath.Separator)) {
		return "", errors.New("peer file path escapes download_dir via symlink")
	}
	return candidate, nil
}

func (h *Handler) ReadPeerFileChunk(
	ctx context.Context,
	req *connect.Request[dlv1.ReadPeerFileChunkRequest],
	stream *connect.ServerStream[dlv1.ReadPeerFileChunkResponse],
) error {
	if _, err := h.requirePeerDownloadsOrigin(req.Header()); err != nil {
		return err
	}
	cleanSrc, err := h.resolveContainedDownloadPath(req.Msg.GetSourcePath(), false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return connect.NewError(connect.CodeNotFound, err)
		}
		return connect.NewError(connect.CodePermissionDenied, err)
	}
	st, err := os.Lstat(cleanSrc)
	if err != nil {
		return connect.NewError(connect.CodeNotFound, err)
	}
	if st.Mode()&os.ModeSymlink != 0 || st.IsDir() || !st.Mode().IsRegular() {
		return connect.NewError(connect.CodePermissionDenied, errors.New("source_path must be a regular non-symlink file inside download_dir"))
	}
	total := st.Size()
	startOff := max(int64(0), req.Msg.GetOffset())
	if startOff > total {
		return connect.NewError(connect.CodeOutOfRange, fmt.Errorf("offset %d exceeds file size %d", startOff, total))
	}

	fullSHA, _, err := computeFileSHA256(cleanSrc)
	if err != nil {
		return connect.NewError(connect.CodeInternal, err)
	}
	mode := uint32(st.Mode().Perm() & 0o666)
	mtimeMs := st.ModTime().UnixMilli()

	if total == 0 || startOff == total {
		return stream.Send(&dlv1.ReadPeerFileChunkResponse{
			TotalBytes:  total,
			Offset:      startOff,
			Eof:         true,
			FileMode:    mode,
			MtimeUnixMs: mtimeMs,
			FullSha256:  fullSHA,
		})
	}

	f, err := os.Open(cleanSrc)
	if err != nil {
		return connect.NewError(connect.CodeInternal, err)
	}
	defer f.Close()
	if _, err := f.Seek(startOff, io.SeekStart); err != nil {
		return connect.NewError(connect.CodeInternal, err)
	}

	maxRead := req.Msg.GetMaxBytes()
	rem := total - startOff
	if maxRead > 0 && maxRead < rem {
		rem = maxRead
	}
	curOff := startOff
	firstFrame := true
	buf := make([]byte, peerChunkMaxBytes)
	for rem > 0 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		toRead := int64(len(buf))
		if rem < toRead {
			toRead = rem
		}
		n, rErr := f.Read(buf[:toRead])
		if n > 0 {
			rem -= int64(n)
			atEOF := (curOff+int64(n) == total) || rem == 0
			chunkCopy := append([]byte(nil), buf[:n]...)
			shaField := ""
			if firstFrame || curOff+int64(n) == total {
				shaField = fullSHA
			}
			firstFrame = false
			if sErr := stream.Send(&dlv1.ReadPeerFileChunkResponse{
				TotalBytes:  total,
				Offset:      curOff,
				Data:        chunkCopy,
				Eof:         atEOF,
				FileMode:    mode,
				MtimeUnixMs: mtimeMs,
				FullSha256:  shaField,
			}); sErr != nil {
				return sErr
			}
			curOff += int64(n)
		}
		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				break
			}
			return connect.NewError(connect.CodeInternal, rErr)
		}
	}
	return nil
}
