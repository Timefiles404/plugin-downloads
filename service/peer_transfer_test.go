package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1/downloadsv1connect"
)

func TestPeerUploadAndDownloadBreakpointResumeAndSHA256Integrity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	dirA := t.TempDir()
	dirB := t.TempDir()

	var cliB downloadsv1connect.DownloadsServiceClient
	var writeChunksSeen atomic.Int64

	hB, err := NewHandler(filepath.Join(dirB, "state"), Options{
		NodeID:             "node-b",
		DefaultDownloadDir: filepath.Join(dirB, "inbox"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hB.Close()

	// Wrap B's HTTP handler so we can inject deterministic network drop on the 6th `WritePeerReceiveChunk` call!
	var failOnceAtChunk6 atomic.Bool
	failOnceAtChunk6.Store(true)

	_, rawHandlerB := downloadsv1connect.NewDownloadsServiceHandler(hB)
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == downloadsv1connect.DownloadsServiceWritePeerReceiveChunkProcedure {
			n := writeChunksSeen.Add(1)
			if n == 6 && failOnceAtChunk6.CompareAndSwap(true, false) {
				http.Error(w, "simulated Wi-Fi drop mid-upload", http.StatusBadGateway)
				return
			}
		}
		rawHandlerB.ServeHTTP(w, r)
	}))
	defer srvB.Close()
	cliB = downloadsv1connect.NewDownloadsServiceClient(srvB.Client(), srvB.URL)

	hA, err := NewHandler(filepath.Join(dirA, "state"), Options{
		NodeID:             "node-a",
		DefaultDownloadDir: filepath.Join(dirA, "inbox"),
		RemoteDownloadsClient: func(targetNode string) downloadsv1connect.DownloadsServiceClient {
			if targetNode == "node-b" {
				return cliB
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hA.Close()

	// 1. Verify relative path traversal `../../pwn.bin` on InitPeerReceive is hard-rejected!
	if _, pwnErr := cliB.InitPeerReceive(ctx, connect.NewRequest(&dlv1.InitPeerReceiveRequest{
		TransferId: "evil-1",
		DestPath:   "../../pwn.bin",
		TotalBytes: 10,
	})); pwnErr == nil {
		t.Fatal("SECURITY BREACH: path traversal '../../pwn.bin' allowed by InitPeerReceive!")
	}

	// 2. Create a 3 MiB random payload (12 chunks of 256 KiB) on Node A
	const payloadBytes = 3 * 1024 * 1024
	payload := make([]byte, payloadBytes)
	_, _ = rand.Read(payload)
	sum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(sum[:])

	srcFileA := filepath.Join(dirA, "dataset.bin")
	if err := os.WriteFile(srcFileA, payload, 0o755); err != nil {
		t.Fatal(err)
	}

	// 3. Start upload A -> B: chunk #6 will hit our simulated Wi-Fi drop after 5 chunks (1.25 MiB) are committed to `.vtlpart`!
	upRes, err := hA.StartPeerUpload(ctx, connect.NewRequest(&dlv1.StartPeerUploadRequest{
		LocalSourcePath: srcFileA,
		TargetNodeId:    "node-b",
		TargetNodeName:  "Mac-Studio-B",
		RemoteDestPath:  "dataset.bin",
	}))
	if err != nil {
		t.Fatal(err)
	}
	upID := upRes.Msg.GetTask().GetId()

	// Wait for simulated failure at chunk 6
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := hA.GetDownloadsSnapshot(ctx, connect.NewRequest(&dlv1.GetDownloadsSnapshotRequest{}))
		var failed bool
		for _, tk := range snap.Msg.GetTasks() {
			if tk.GetId() == upID && tk.GetStatus() == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_FAILED {
				failed = true
				break
			}
		}
		if failed {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	// Verify `.vtlpart` exists on Node B with exact 5 * 256 KiB = 1,310,720 bytes committed!
	destOnB := filepath.Join(dirB, "inbox", "dataset.bin")
	partSt, err := os.Stat(destOnB + ".vtlpart")
	if err != nil || partSt.Size() != 5*peerChunkMaxBytes {
		t.Fatalf("expected .vtlpart with %d committed bytes on B, stat=%+v err=%v", 5*peerChunkMaxBytes, partSt, err)
	}
	chunksBeforeResume := writeChunksSeen.Load()

	// 4. Resume upload -> MUST send ONLY the remaining 7 chunks (12 - 5 = 7) without re-sending the first 5 chunks!
	if _, err := hA.ControlDownload(ctx, connect.NewRequest(&dlv1.ControlDownloadRequest{
		TaskId: upID,
		Action: "resume",
	})); err != nil {
		t.Fatal(err)
	}
	finalUp, err := hA.awaitJobTerminal(ctx, upID)
	if err != nil {
		t.Fatalf("resumed peer upload failed: %v", err)
	}
	if finalUp.GetActualSha256() != wantSHA {
		t.Fatalf("SHA-256 mismatch: got %s, want %s", finalUp.GetActualSha256(), wantSHA)
	}
	resumedChunksSent := writeChunksSeen.Load() - chunksBeforeResume
	if resumedChunksSent != 7 {
		t.Fatalf("breakpoint resume re-sent committed chunks! expected exactly 7 remaining chunks, saw %d", resumedChunksSent)
	}
	gotB, err := os.ReadFile(destOnB)
	if err != nil || !bytes.Equal(gotB, payload) {
		t.Fatal("final file bytes on Node B do not match Node A payload")
	}

	// 5. Verify Peer Download (`StartPeerDownload` A <- B) with `wait_for_completion: true` and SHA-256 verification!
	pulledPathA := filepath.Join(dirA, "inbox", "pulled-from-b.bin")
	dlRes, err := hA.StartPeerDownload(ctx, connect.NewRequest(&dlv1.StartPeerDownloadRequest{
		SourceNodeId:      "node-b",
		SourceNodeName:    "Mac-Studio-B",
		RemoteSourcePath:  destOnB,
		LocalDestPath:     pulledPathA,
		ExpectedSha256:    wantSHA,
		WaitForCompletion: true,
	}))
	if err != nil {
		t.Fatalf("StartPeerDownload failed: %v", err)
	}
	if dlRes.Msg.GetTask().GetStatus() != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED peer download, got %+v", dlRes.Msg.GetTask())
	}
	gotPulled, err := os.ReadFile(pulledPathA)
	if err != nil || !bytes.Equal(gotPulled, payload) {
		t.Fatal("pulled file bytes on Node A do not match Node B file")
	}
}

func TestRecordPeerTransferAuthAndNonPeerOverwriteGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	h, err := NewHandler(filepath.Join(dir, "state"), Options{
		NodeID:             "node-local",
		DefaultDownloadDir: filepath.Join(dir, "inbox"),
		InternalToken:      "tok-downloads-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	// 1. Missing internal token -> PermissionDenied
	unauthReq := connect.NewRequest(&dlv1.RecordPeerTransferRequest{
		TaskId:     "xul-abc12345",
		PeerNodeId: "node-peer",
		Filename:   "report.pdf",
	})
	if _, err := h.RecordPeerTransfer(ctx, unauthReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("expected PermissionDenied without internal token, got %v", err)
	}

	// 2. Remote peer header -> PermissionDenied even with token
	remReq := connect.NewRequest(&dlv1.RecordPeerTransferRequest{
		TaskId:     "xul-abc12345",
		PeerNodeId: "node-peer",
		Filename:   "report.pdf",
	})
	remReq.Header().Set("X-Vantaloom-Internal-Token", "tok-downloads-secret")
	remReq.Header().Set("X-Vantaloom-Origin-Node", "node-evil")
	if _, err := h.RecordPeerTransfer(ctx, remReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("expected PermissionDenied from remote peer, got %v", err)
	}

	// 3. Invalid task_id prefix (not xul-/xdl-) -> InvalidArgument
	badIDReq := connect.NewRequest(&dlv1.RecordPeerTransferRequest{
		TaskId:     "dl-existing",
		PeerNodeId: "node-peer",
		Filename:   "report.pdf",
	})
	badIDReq.Header().Set("X-Vantaloom-Internal-Token", "tok-downloads-secret")
	if _, err := h.RecordPeerTransfer(ctx, badIDReq); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("expected InvalidArgument for non-xul/xdl task_id, got %v", err)
	}

	// 4. Seed an existing HTTP/callback-bound job under a colliding ID and verify overwrite is refused
	h.mu.Lock()
	h.jobs["xul-collide1"] = &liveJob{
		task: persistedTask{
			ID:         "xul-collide1",
			SourceKind: int32(dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_UNSPECIFIED),
			Origin:     &persistedOrigin{CallerPluginID: "builtin.acp", CallbackMetaJSON: `{"runtimeId":"codex"}`},
		},
	}
	h.mu.Unlock()

	collideReq := connect.NewRequest(&dlv1.RecordPeerTransferRequest{
		TaskId:     "xul-collide1",
		PeerNodeId: "node-peer",
		Filename:   "hijack.bin",
		Status:     dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED,
	})
	collideReq.Header().Set("X-Vantaloom-Internal-Token", "tok-downloads-secret")
	if _, err := h.RecordPeerTransfer(ctx, collideReq); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("expected FailedPrecondition when colliding with HTTP/callback task, got %v", err)
	}

	// 5. Valid authenticated peer transfer record succeeds
	okReq := connect.NewRequest(&dlv1.RecordPeerTransferRequest{
		TaskId:     "xul-valid999",
		PeerNodeId: "node-peer",
		Filename:   "clean.bin",
		TotalBytes: 1024,
		Status:     dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED,
	})
	okReq.Header().Set("X-Vantaloom-Internal-Token", "tok-downloads-secret")
	if _, err := h.RecordPeerTransfer(ctx, okReq); err != nil {
		t.Fatalf("valid RecordPeerTransfer failed: %v", err)
	}
}
