package service

import (
	"connectrpc.com/connect"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	dl "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
)

func TestBootstrapPauseRestartThroughSelectedProxy(t *testing.T) {
	old := make(chan struct{}, 1)
	stopped := make(chan struct{}, 1)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case old <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
			select {
			case stopped <- struct{}{}:
			default:
			}
		case <-time.After(4 * time.Second):
		}
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "5")
		w.Write([]byte("hello"))
	}))
	defer second.Close()
	h, err := NewHandler(t.TempDir(), Options{DefaultDownloadDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ctx := context.Background()
	run := func(proxy string) string {
		r, err := h.StartDownload(ctx, connect.NewRequest(&dl.StartDownloadRequest{Url: "http://artifact.invalid/demo", Filename: "demo.part", Threads: 1, ProxyId: proxy, ExpectedSha256: fmt.Sprintf("%x", sha256.Sum256([]byte("hello"))), Origin: &dl.DownloadCallerOrigin{CallerPluginId: "kernel.bootstrap", ArtifactKey: "bootstrap:demo"}}))
		if err != nil {
			t.Fatal(err)
		}
		return r.Msg.Task.Id
	}
	id := run(first.URL)
	select {
	case <-old:
	case <-time.After(3 * time.Second):
		t.Fatal("no proxy request")
	}
	start := time.Now()
	if _, err = h.ControlDownload(ctx, connect.NewRequest(&dl.ControlDownloadRequest{TaskId: id, Action: "pause"})); err != nil {
		t.Fatal(err)
	}
	if run(second.URL) != id {
		t.Fatal("did not reuse paused task")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("first proxy still active")
	}
	for time.Since(start) < 2*time.Second {
		r, _ := h.GetDownloadsSnapshot(ctx, connect.NewRequest(&dl.GetDownloadsSnapshotRequest{}))
		if len(r.Msg.Tasks) != 1 {
			t.Fatal("duplicate tasks")
		}
		item := r.Msg.Tasks[0]
		if item.Status == dl.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED && item.ProxyId == second.URL {
			t.Log("completed after", time.Since(start))
			return
		}
		if item.ErrorMessage != "" {
			t.Fatal(item.ErrorMessage)
		}
		time.Sleep(time.Millisecond * 10)
	}
	t.Fatal("new proxy failed")
}
