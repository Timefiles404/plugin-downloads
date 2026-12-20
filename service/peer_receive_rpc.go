package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	"vantaloom.dev/sdk/go/fsutil"
	"vantaloom.dev/sdk/go/node"
)

const peerChunkMaxBytes = 256 * 1024

type peerReceiveManifest struct {
	TransferID     string `json:"transferId"`
	OriginNode     string `json:"originNode,omitempty"`
	DestPath       string `json:"destPath"`
	TotalBytes     int64  `json:"totalBytes"`
	ExpectedSHA256 string `json:"expectedSha256"`
	FileMode       uint32 `json:"fileMode,omitempty"`
	MtimeUnixMs    int64  `json:"mtimeUnixMs,omitempty"`
}

type activePeerReceive struct {
	mu             sync.Mutex
	transferID     string
	originNode     string
	destPath       string
	partPath       string
	manifestPath   string
	totalBytes     int64
	committed      int64
	expectedSHA256 string
	fileMode       uint32
	mtimeUnixMs    int64
	file           *os.File
}

func (h *Handler) closeAllActiveReceives() {
	h.recvMu.Lock()
	list := make([]*activePeerReceive, 0, len(h.receives))
	for id, r := range h.receives {
		list = append(list, r)
		delete(h.receives, id)
	}
	clear(h.activeDestPaths)
	h.recvMu.Unlock()

	for _, r := range list {
		r.mu.Lock()
		if r.file != nil {
			_ = r.file.Close()
			r.file = nil
		}
		r.mu.Unlock()
	}
}

func loadPeerReceiveManifest(path string) (peerReceiveManifest, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return peerReceiveManifest{}, false
	}
	var m peerReceiveManifest
	if json.Unmarshal(b, &m) != nil || m.TransferID == "" {
		return peerReceiveManifest{}, false
	}
	return m, true
}

func savePeerReceiveManifest(path string, m peerReceiveManifest) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return fsutil.AtomicWriteFile(path, b, false)
}

func applySafePeerMtime(path string, mtimeMs int64) {
	_ = os.Chmod(path, 0o644)
	if mtimeMs > 0 {
		mt := time.UnixMilli(mtimeMs)
		_ = os.Chtimes(path, mt, mt)
	}
}

// requirePeerDownloadsOrigin rejects unauthenticated external HTTP callers on `:8790` from invoking internal
// peer-to-peer file-chunk data-plane RPCs (`InitPeerReceive`, `WritePeerReceiveChunk`, `AbortPeerReceive`, `ReadPeerFileChunk`).
func (h *Handler) requirePeerDownloadsOrigin(hdr http.Header) (string, error) {
	originNode := strings.TrimSpace(hdr.Get(node.HeaderOriginNode))
	if h.kernelURL == "" {
		return originNode, nil // standalone in-process unit test mode
	}
	originPlugin := strings.TrimSpace(hdr.Get(node.HeaderOriginPlugin))
	if originNode == "" || originPlugin != "builtin.downloads" {
		return "", connect.NewError(connect.CodePermissionDenied, errors.New("peer data-plane RPC restricted to authenticated remote builtin.downloads"))
	}
	return originNode, nil
}

func (h *Handler) InitPeerReceive(_ context.Context, req *connect.Request[dlv1.InitPeerReceiveRequest]) (*connect.Response[dlv1.InitPeerReceiveResponse], error) {
	originNode, err := h.requirePeerDownloadsOrigin(req.Header())
	if err != nil {
		return nil, err
	}
	in := req.Msg
	xferID := strings.TrimSpace(in.GetTransferId())
	if xferID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("transfer_id is required"))
	}
	total := in.GetTotalBytes()
	if total < 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("total_bytes must be >= 0"))
	}
	expSHA := strings.ToLower(strings.TrimSpace(in.GetExpectedSha256()))
	destPath, err := h.resolveContainedDownloadPath(in.GetDestPath(), true)
	if err != nil {
		return nil, connect.NewError(connect.CodePermissionDenied, err)
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	// Re-verify containment after directory creation so no symlinked directory component can escape DownloadDir!
	if _, err := h.resolveContainedDownloadPath(destPath, true); err != nil {
		return nil, connect.NewError(connect.CodePermissionDenied, err)
	}

	partPath := destPath + ".vtlpart"
	manifestPath := destPath + ".vtlpart.json"
	for _, p := range []string{destPath, partPath, manifestPath} {
		if err := rejectIfSymlink(p); err != nil {
			return nil, connect.NewError(connect.CodePermissionDenied, err)
		}
	}

	if expSHA != "" {
		if st, sErr := os.Stat(destPath); sErr == nil && !st.IsDir() && st.Size() == total {
			if verifyFileSHA256(destPath, expSHA) == nil {
				return connect.NewResponse(&dlv1.InitPeerReceiveResponse{
					TransferId:       xferID,
					ResolvedDestPath: destPath,
					CommittedOffset:  total,
					AlreadyCompleted: true,
					ActualSha256:     expSHA,
				}), nil
			}
		}
	}

	h.recvMu.Lock()
	if activeID, busy := h.activeDestPaths[destPath]; busy && activeID != xferID {
		h.recvMu.Unlock()
		return nil, connect.NewError(connect.CodeAborted, fmt.Errorf("destination %q is busy with another active transfer", filepath.Base(destPath)))
	}
	if existing, ok := h.receives[xferID]; ok {
		if existing.originNode != "" && originNode != "" && existing.originNode != originNode {
			h.recvMu.Unlock()
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New("transfer_id owned by another peer"))
		}
		existing.mu.Lock()
		if existing.file != nil {
			_ = existing.file.Close()
			existing.file = nil
		}
		existing.mu.Unlock()
		delete(h.activeDestPaths, existing.destPath)
		delete(h.receives, xferID)
	}
	h.activeDestPaths[destPath] = xferID
	h.recvMu.Unlock()

	releaseDestLock := func() {
		h.recvMu.Lock()
		if h.activeDestPaths[destPath] == xferID {
			delete(h.activeDestPaths, destPath)
		}
		h.recvMu.Unlock()
	}

	if total == 0 {
		defer releaseDestLock()
		if err := os.WriteFile(destPath, nil, 0o644); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		if expSHA != "" {
			if err := verifyFileSHA256(destPath, expSHA); err != nil {
				_ = os.Remove(destPath)
				return nil, connect.NewError(connect.CodeDataLoss, err)
			}
		}
		applySafePeerMtime(destPath, in.GetMtimeUnixMs())
		actual, _, _ := computeFileSHA256(destPath)
		return connect.NewResponse(&dlv1.InitPeerReceiveResponse{
			TransferId:       xferID,
			ResolvedDestPath: destPath,
			CommittedOffset:  0,
			AlreadyCompleted: true,
			ActualSha256:     actual,
		}), nil
	}

	var committed int64
	if m, hasM := loadPeerReceiveManifest(manifestPath); hasM &&
		m.TransferID == xferID && (m.OriginNode == "" || originNode == "" || m.OriginNode == originNode) &&
		m.TotalBytes == total && strings.EqualFold(m.ExpectedSHA256, expSHA) {
		if st, sErr := os.Lstat(partPath); sErr == nil && st.Mode().IsRegular() && st.Size() <= total {
			committed = st.Size()
		}
	}

	var f *os.File
	if committed > 0 {
		f, err = os.OpenFile(partPath, os.O_RDWR, 0o644)
		if err == nil {
			_, err = f.Seek(committed, io.SeekStart)
		}
	}
	if f == nil || err != nil {
		committed = 0
		f, err = os.OpenFile(partPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			releaseDestLock()
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		if mErr := savePeerReceiveManifest(manifestPath, peerReceiveManifest{
			TransferID:     xferID,
			OriginNode:     originNode,
			DestPath:       destPath,
			TotalBytes:     total,
			ExpectedSHA256: expSHA,
			FileMode:       in.GetFileMode(),
			MtimeUnixMs:    in.GetMtimeUnixMs(),
		}); mErr != nil {
			_ = f.Close()
			releaseDestLock()
			return nil, connect.NewError(connect.CodeInternal, mErr)
		}
	}

	rec := &activePeerReceive{
		transferID:     xferID,
		originNode:     originNode,
		destPath:       destPath,
		partPath:       partPath,
		manifestPath:   manifestPath,
		totalBytes:     total,
		committed:      committed,
		expectedSHA256: expSHA,
		fileMode:       in.GetFileMode(),
		mtimeUnixMs:    in.GetMtimeUnixMs(),
		file:           f,
	}
	h.recvMu.Lock()
	h.receives[xferID] = rec
	h.activeDestPaths[destPath] = xferID
	h.recvMu.Unlock()

	return connect.NewResponse(&dlv1.InitPeerReceiveResponse{
		TransferId:       xferID,
		ResolvedDestPath: destPath,
		CommittedOffset:  committed,
	}), nil
}

func (h *Handler) WritePeerReceiveChunk(_ context.Context, req *connect.Request[dlv1.WritePeerReceiveChunkRequest]) (*connect.Response[dlv1.WritePeerReceiveChunkResponse], error) {
	originNode, err := h.requirePeerDownloadsOrigin(req.Header())
	if err != nil {
		return nil, err
	}
	in := req.Msg
	xferID := strings.TrimSpace(in.GetTransferId())

	h.recvMu.Lock()
	rec := h.receives[xferID]
	h.recvMu.Unlock()
	if rec == nil {
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("peer receive session %q not initialized", xferID))
	}
	if rec.originNode != "" && originNode != "" && rec.originNode != originNode {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("transfer_id owned by another peer"))
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.file == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("peer receive session closed"))
	}
	if in.GetOffset() != rec.committed {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("chunk offset mismatch: got %d, want %d", in.GetOffset(), rec.committed))
	}
	data := in.GetData()
	if rec.committed+int64(len(data)) > rec.totalBytes {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("chunk exceeds declared total_bytes"))
	}
	if len(data) > 0 {
		n, wErr := rec.file.Write(data)
		if wErr != nil || n != len(data) {
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("write .vtlpart failed: %w", wErr))
		}
		rec.committed += int64(n)
	}

	if !in.GetEof() {
		return connect.NewResponse(&dlv1.WritePeerReceiveChunkResponse{
			CommittedOffset:  rec.committed,
			Completed:        false,
			ResolvedDestPath: rec.destPath,
		}), nil
	}

	if rec.committed != rec.totalBytes {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("EOF received at offset %d before total_bytes %d", rec.committed, rec.totalBytes))
	}
	_ = rec.file.Sync()
	_ = rec.file.Close()
	rec.file = nil

	h.recvMu.Lock()
	delete(h.receives, xferID)
	if h.activeDestPaths[rec.destPath] == xferID {
		delete(h.activeDestPaths, rec.destPath)
	}
	h.recvMu.Unlock()

	if symErr := rejectIfSymlink(rec.destPath); symErr != nil {
		_ = os.Remove(rec.partPath)
		_ = os.Remove(rec.manifestPath)
		return nil, connect.NewError(connect.CodePermissionDenied, symErr)
	}

	expSHA := firstNonEmptyStr(in.GetExpectedSha256(), rec.expectedSHA256)
	actualSHA, _, shaErr := computeFileSHA256(rec.partPath)
	if shaErr != nil {
		return nil, connect.NewError(connect.CodeInternal, shaErr)
	}
	if expSHA != "" && !strings.EqualFold(actualSHA, expSHA) {
		_ = os.Remove(rec.partPath)
		_ = os.Remove(rec.manifestPath)
		return nil, connect.NewError(connect.CodeDataLoss, fmt.Errorf("SHA-256 mismatch on received file: expected %s, got %s", expSHA, actualSHA))
	}

	if err := os.Rename(rec.partPath, rec.destPath); err != nil {
		_ = os.Remove(rec.destPath)
		if rErr := os.Rename(rec.partPath, rec.destPath); rErr != nil {
			return nil, connect.NewError(connect.CodeInternal, rErr)
		}
	}
	_ = os.Remove(rec.manifestPath)
	applySafePeerMtime(rec.destPath, rec.mtimeUnixMs)

	return connect.NewResponse(&dlv1.WritePeerReceiveChunkResponse{
		CommittedOffset:  rec.committed,
		Completed:        true,
		ActualSha256:     actualSHA,
		ResolvedDestPath: rec.destPath,
	}), nil
}

func (h *Handler) AbortPeerReceive(_ context.Context, req *connect.Request[dlv1.AbortPeerReceiveRequest]) (*connect.Response[dlv1.AbortPeerReceiveResponse], error) {
	originNode, err := h.requirePeerDownloadsOrigin(req.Header())
	if err != nil {
		return nil, err
	}
	xferID := strings.TrimSpace(req.Msg.GetTransferId())
	h.recvMu.Lock()
	rec := h.receives[xferID]
	if rec != nil && rec.originNode != "" && originNode != "" && rec.originNode != originNode {
		h.recvMu.Unlock()
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("transfer_id owned by another peer"))
	}
	if rec != nil {
		delete(h.receives, xferID)
		if h.activeDestPaths[rec.destPath] == xferID {
			delete(h.activeDestPaths, rec.destPath)
		}
	}
	h.recvMu.Unlock()
	if rec == nil {
		return connect.NewResponse(&dlv1.AbortPeerReceiveResponse{Aborted: false}), nil
	}
	rec.mu.Lock()
	if rec.file != nil {
		_ = rec.file.Close()
		rec.file = nil
	}
	_ = os.Remove(rec.partPath)
	_ = os.Remove(rec.manifestPath)
	rec.mu.Unlock()
	return connect.NewResponse(&dlv1.AbortPeerReceiveResponse{Aborted: true}), nil
}
