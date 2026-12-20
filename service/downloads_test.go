package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	npv1 "vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1/network_proxyv1connect"
)

func TestMultiThreadedRangeDownloadPauseResumeAndPluginOrigin(t *testing.T) {
	// Generate a 3.2 MiB deterministic binary payload (> 2 MiB segmentMinBytes)
	payload := make([]byte, 3300*1024)
	_, _ = rand.Read(payload)
	sum := sha256.Sum256(payload)
	expectedHash := hex.EncodeToString(sum[:])

	var rangeHits atomic.Int32
	slowGate := make(chan struct{})
	var gateClosed atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Disposition", `attachment; filename="agy-win-x64.tar.gz"`)
		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		// Parse `bytes=start-end`
		spec := strings.TrimPrefix(rng, "bytes=")
		parts := strings.SplitN(spec, "-", 2)
		start, _ := strconv.Atoi(parts[0])
		end := len(payload) - 1
		if parts[1] != "" {
			end, _ = strconv.Atoi(parts[1])
		}
		if end >= len(payload) {
			end = len(payload) - 1
		}
		if !(start == 0 && end == 0) {
			rangeHits.Add(1)
			// Hold first real segment briefly until test exercises Pause -> Resume!
			if !gateClosed.Load() {
				chunkMid := min(end+1, start+128*1024)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[start:chunkMid])
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-slowGate:
				case <-r.Context().Done():
					return
				}
				_, _ = w.Write(payload[chunkMid : end+1])
				return
			}
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer srv.Close()

	dlDir := filepath.Join(t.TempDir(), "out")
	h, err := NewHandler(t.TempDir(), Options{DefaultDownloadDir: dlDir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()

	ctx := context.Background()

	// 1. Parse URL
	parsed, err := h.ParseDownloadUrl(ctx, connect.NewRequest(&dlv1.ParseDownloadUrlRequest{
		Url: srv.URL + "/download",
	}))
	if err != nil {
		t.Fatalf("ParseDownloadUrl failed: %v", err)
	}
	if !parsed.Msg.GetMetadata().GetResumable() || parsed.Msg.GetMetadata().GetSuggestedFilename() != "agy-win-x64.tar.gz" {
		t.Fatalf("unexpected parsed metadata: %+v", parsed.Msg.GetMetadata())
	}

	// 2. Start 4-thread plugin-triggered download
	startRes, err := h.StartDownload(ctx, connect.NewRequest(&dlv1.StartDownloadRequest{
		Url:            srv.URL + "/download",
		Filename:       parsed.Msg.GetMetadata().GetSuggestedFilename(),
		Threads:        4,
		ExpectedSha256: expectedHash,
		Origin: &dlv1.DownloadCallerOrigin{
			CallerPluginId:   "builtin.acp-antigravity",
			CallerPluginName: "Antigravity",
			ArtifactKey:      "acp-runtime:antigravity",
		},
	}))
	if err != nil {
		t.Fatalf("StartDownload failed: %v", err)
	}
	taskID := startRes.Msg.GetTask().GetId()

	// Wait until 4 range threads hit the server
	deadline := time.Now().Add(5 * time.Second)
	for rangeHits.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if rangeHits.Load() < 4 {
		t.Fatalf("expected 4 concurrent Range threads, got %d", rangeHits.Load())
	}

	// 3. Pause mid-flight and verify status is deterministically PAUSED (not lost!)
	pauseRes, err := h.ControlDownload(ctx, connect.NewRequest(&dlv1.ControlDownloadRequest{
		TaskId: taskID,
		Action: "pause",
	}))
	if err != nil || pauseRes.Msg.GetTask().GetStatus() != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_PAUSED {
		t.Fatalf("expected PAUSED status, got %+v (err=%v)", pauseRes, err)
	}

	// 4. Unblock gate and Resume from `.part0..3` breakpoints!
	gateClosed.Store(true)
	close(slowGate)

	if _, err := h.ControlDownload(ctx, connect.NewRequest(&dlv1.ControlDownloadRequest{
		TaskId: taskID,
		Action: "resume",
	})); err != nil {
		t.Fatalf("Resume failed: %v", err)
	}

	// Wait for COMPLETED
	var finalTask *dlv1.DownloadTask
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := h.GetDownloadsSnapshot(ctx, connect.NewRequest(&dlv1.GetDownloadsSnapshotRequest{}))
		if len(snap.Msg.GetTasks()) > 0 {
			finalTask = snap.Msg.GetTasks()[0]
			if finalTask.GetStatus() == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED ||
				finalTask.GetStatus() == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_FAILED {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finalTask == nil || finalTask.GetStatus() != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED download, got %+v", finalTask)
	}
	if finalTask.GetOrigin().GetArtifactKey() != "acp-runtime:antigravity" {
		t.Fatalf("expected plugin origin preserved, got %+v", finalTask.GetOrigin())
	}

	gotBytes, err := os.ReadFile(finalTask.GetDestPath())
	if err != nil || !bytes.Equal(gotBytes, payload) {
		t.Fatalf("assembled file bytes did not match original 3.2MiB payload! len=%d err=%v", len(gotBytes), err)
	}
}

type failingProxyClient struct {
	network_proxyv1connect.UnimplementedNetworkProxyServiceHandler
	err error
}

func (f *failingProxyClient) ListProxies(context.Context, *connect.Request[npv1.ListProxiesRequest]) (*connect.Response[npv1.ListProxiesResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) UpsertProxy(context.Context, *connect.Request[npv1.UpsertProxyRequest]) (*connect.Response[npv1.UpsertProxyResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) BatchImportProxies(context.Context, *connect.Request[npv1.BatchImportProxiesRequest]) (*connect.Response[npv1.BatchImportProxiesResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) DeleteProxy(context.Context, *connect.Request[npv1.DeleteProxyRequest]) (*connect.Response[npv1.DeleteProxyResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) RefreshSubscription(context.Context, *connect.Request[npv1.RefreshSubscriptionRequest]) (*connect.Response[npv1.RefreshSubscriptionResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) SelectSubscriptionNode(context.Context, *connect.Request[npv1.SelectSubscriptionNodeRequest]) (*connect.Response[npv1.SelectSubscriptionNodeResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) ProbeProxy(context.Context, *connect.Request[npv1.ProbeProxyRequest]) (*connect.Response[npv1.ProbeProxyResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) UpdateProxySettings(context.Context, *connect.Request[npv1.UpdateProxySettingsRequest]) (*connect.Response[npv1.UpdateProxySettingsResponse], error) {
	return nil, f.err
}
func (f *failingProxyClient) ResolveLocalProxyEndpoint(context.Context, *connect.Request[npv1.ResolveLocalProxyEndpointRequest]) (*connect.Response[npv1.ResolveLocalProxyEndpointResponse], error) {
	return nil, f.err
}

func TestFailFastOutboundProxyLimitReaderETagResumeAnd416Rejection(t *testing.T) {
	ctx := context.Background()

	// 1. Zero direct-traffic leak when explicit ProxyId has proxyClient == nil OR "default" fails resolution!
	var directHits atomic.Int32
	secretSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		directHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secret"))
	}))
	defer secretSrv.Close()

	hNilProxy, err := NewHandler(t.TempDir(), Options{DefaultDownloadDir: t.TempDir(), ProxyClient: nil})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hNilProxy.Close() }()

	if _, err := hNilProxy.ParseDownloadUrl(ctx, connect.NewRequest(&dlv1.ParseDownloadUrlRequest{
		Url:     secretSrv.URL + "/a.bin",
		ProxyId: "px-must-exist",
	})); err == nil {
		t.Fatalf("expected ParseDownloadUrl with explicit ProxyId and nil ProxyClient to fail fast")
	}
	if _, err := hNilProxy.StartDownload(ctx, connect.NewRequest(&dlv1.StartDownloadRequest{
		Url:     secretSrv.URL + "/a.bin",
		ProxyId: "px-must-exist",
	})); err == nil {
		t.Fatalf("expected StartDownload with explicit ProxyId and nil ProxyClient to fail fast")
	}

	hBrokenDef, err := NewHandler(t.TempDir(), Options{
		DefaultDownloadDir: t.TempDir(),
		ProxyClient:        &failingProxyClient{err: errors.New("default proxy offline")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hBrokenDef.Close() }()

	if _, err := hBrokenDef.ParseDownloadUrl(ctx, connect.NewRequest(&dlv1.ParseDownloadUrlRequest{
		Url:     secretSrv.URL + "/a.bin",
		ProxyId: "default",
	})); err == nil {
		t.Fatalf("expected ParseDownloadUrl with failing default proxy to fail fast")
	}
	if directHits.Load() != 0 {
		t.Fatalf("SECURITY LEAK: direct server received %d requests despite failed proxy resolution!", directHits.Load())
	}

	// 2. Misbehaving server sending extra bytes beyond Range end must be bounded by io.LimitReader!
	payload := bytes.Repeat([]byte("ABCD1234"), 300*1024) // 2.4 MiB (> 2 MiB segmentMinBytes)
	sum := sha256.Sum256(payload)
	expectedHash := hex.EncodeToString(sum[:])

	overSendSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"v1-etag"`)
		rng := r.Header.Get("Range")
		if rng == "" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		spec := strings.TrimPrefix(rng, "bytes=")
		parts := strings.SplitN(spec, "-", 2)
		start, _ := strconv.Atoi(parts[0])
		end := len(payload) - 1
		if parts[1] != "" {
			end, _ = strconv.Atoi(parts[1])
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
		// Deliberately send 16 KiB of trailing garbage past the requested Range end!
		_, _ = w.Write(bytes.Repeat([]byte("X"), 16*1024))
	}))
	defer overSendSrv.Close()

	hDl, err := NewHandler(t.TempDir(), Options{DefaultDownloadDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hDl.Close() }()

	stRes, err := hDl.StartDownload(ctx, connect.NewRequest(&dlv1.StartDownloadRequest{
		Url:            overSendSrv.URL + "/oversend.bin",
		Threads:        4,
		ExpectedSha256: expectedHash,
	}))
	if err != nil {
		t.Fatalf("StartDownload oversend failed: %v", err)
	}
	waitTaskTerminal := func(handler *Handler, id string) *dlv1.DownloadTask {
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			snap, _ := handler.GetDownloadsSnapshot(ctx, connect.NewRequest(&dlv1.GetDownloadsSnapshotRequest{}))
			for _, tk := range snap.Msg.GetTasks() {
				if tk.GetId() == id && (tk.GetStatus() == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED ||
					tk.GetStatus() == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_FAILED) {
					return tk
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	doneTask := waitTaskTerminal(hDl, stRes.Msg.GetTask().GetId())
	if doneTask == nil || doneTask.GetStatus() != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED {
		t.Fatalf("expected io.LimitReader bounded download to COMPLETE with matching SHA-256, got %+v", doneTask)
	}

	// 3. ETag mismatch on resume + HTTP 416 rejection:
	// First test HTTP 416 on resume NEVER treated as COMPLETED!
	var return416OnRange atomic.Bool
	smallPayload := bytes.Repeat([]byte("Z"), 64*1024)
	srv416 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"etag-416"`)
		rng := r.Header.Get("Range")
		if rng == "bytes=0-0" {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(smallPayload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(smallPayload[:1])
			return
		}
		if return416OnRange.Load() {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(smallPayload)
	}))
	defer srv416.Close()

	dlDir416 := t.TempDir()
	dest416 := filepath.Join(dlDir416, "broken416.bin")
	// Pre-seed a truncated 100-byte `.part` + matching `.part.json` manifest, then make server return 416!
	_ = os.WriteFile(dest416+".part", []byte(strings.Repeat("Z", 100)), 0o644)
	_ = writeSidecarManifest(dest416+".part.json", partSidecarManifest{
		URL:        srv416.URL + "/broken416.bin",
		ETag:       `"etag-416"`,
		TotalBytes: int64(len(smallPayload)),
		Segmented:  false,
	})
	return416OnRange.Store(true)

	h416, err := NewHandler(t.TempDir(), Options{DefaultDownloadDir: dlDir416})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h416.Close() }()

	// Seed a paused job directly and resume it against the 416 server
	j416 := &liveJob{
		task: persistedTask{
			ID:        "dl-test416",
			URL:       srv416.URL + "/broken416.bin",
			Filename:  "broken416.bin",
			DestPath:  dest416,
			Threads:   1,
			Resumable: true,
			Status:    int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_PAUSED),
		},
	}
	h416.mu.Lock()
	h416.jobs["dl-test416"] = j416
	h416.jobOrder = append(h416.jobOrder, "dl-test416")
	h416.mu.Unlock()

	if _, err := h416.ControlDownload(ctx, connect.NewRequest(&dlv1.ControlDownloadRequest{
		TaskId: "dl-test416",
		Action: "resume",
	})); err != nil {
		t.Fatalf("ControlDownload resume: %v", err)
	}
	res416 := waitTaskTerminal(h416, "dl-test416")
	if res416 == nil || res416.GetStatus() != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_FAILED {
		t.Fatalf("expected HTTP 416 download to FAIL (never complete with partial bytes!), got %+v", res416)
	}

	// 4. ETag change on resume wipes stale `.part` bytes and downloads clean v2 file!
	v2Payload := bytes.Repeat([]byte("NEW2"), 16*1024)
	srvETag := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"etag-v2"`)
		w.Header().Set("Last-Modified", "Wed, 21 Oct 2026 07:28:00 GMT")
		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(v2Payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(v2Payload[:1])
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(v2Payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(v2Payload)
	}))
	defer srvETag.Close()

	dlDirETag := t.TempDir()
	destETag := filepath.Join(dlDirETag, "asset.bin")
	// Pre-seed stale v1 `.part` bytes (`"OLD1..."`) with `"etag-v1"` in `.part.json`
	_ = os.WriteFile(destETag+".part", bytes.Repeat([]byte("OLD1"), 4*1024), 0o644)
	_ = writeSidecarManifest(destETag+".part.json", partSidecarManifest{
		URL:          srvETag.URL + "/asset.bin",
		ETag:         `"etag-v1"`,
		LastModified: "Tue, 20 Oct 2026 07:28:00 GMT",
		TotalBytes:   int64(len(v2Payload)),
		Segmented:    false,
	})
	jETag := &liveJob{
		task: persistedTask{
			ID:        "dl-etag",
			URL:       srvETag.URL + "/asset.bin",
			Filename:  "asset.bin",
			DestPath:  destETag,
			Threads:   1,
			Resumable: true,
			Status:    int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_PAUSED),
		},
	}
	h416.mu.Lock()
	h416.jobs["dl-etag"] = jETag
	h416.jobOrder = append(h416.jobOrder, "dl-etag")
	h416.mu.Unlock()

	if _, err := h416.ControlDownload(ctx, connect.NewRequest(&dlv1.ControlDownloadRequest{
		TaskId: "dl-etag",
		Action: "resume",
	})); err != nil {
		t.Fatalf("ControlDownload resume etag: %v", err)
	}
	resETag := waitTaskTerminal(h416, "dl-etag")
	if resETag == nil || resETag.GetStatus() != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED {
		t.Fatalf("expected ETag-changed resume to cleanly restart and COMPLETE, got %+v", resETag)
	}
	gotV2, err := os.ReadFile(destETag)
	if err != nil || !bytes.Equal(gotV2, v2Payload) {
		t.Fatalf("expected clean v2 payload without stale OLD1 prefix, got len=%d", len(gotV2))
	}
}

func TestVerifyFileDigestSupportsSHA256AndSHA512(t *testing.T) {
	f := filepath.Join(t.TempDir(), "cli_mac_arm64.tar.gz")
	data := []byte("antigravity-signed-release-tarball")
	if err := os.WriteFile(f, data, 0o600); err != nil {
		t.Fatal(err)
	}
	s256 := sha256.Sum256(data)
	s512 := sha512.Sum512(data)
	hex256 := hex.EncodeToString(s256[:])
	hex512 := hex.EncodeToString(s512[:])

	if err := verifyFileSHA256(f, hex256); err != nil {
		t.Fatalf("SHA-256 verify failed: %v", err)
	}
	if err := verifyFileSHA256(f, hex512); err != nil {
		t.Fatalf("SHA-512 verify failed: %v", err)
	}
	if err := verifyFileSHA256(f, "sha512:"+hex512); err != nil {
		t.Fatalf("prefixed SHA-512 verify failed: %v", err)
	}
	if err := verifyFileSHA256(f, strings.Repeat("0", 128)); err == nil {
		t.Fatalf("expected mismatched SHA-512 to fail")
	}
	if err := verifyFileSHA256(f, "abc123"); err == nil {
		t.Fatalf("expected malformed short digest to fail")
	}
}
