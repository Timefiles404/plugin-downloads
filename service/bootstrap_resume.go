package service

import (
	"connectrpc.com/connect"
	"strings"
	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
)

// Only a matching bootstrap task may reuse this destination. A changed URL
// goes through the dispatcher's validation of the sidecar before any append.
func (h *Handler) reuseBootstrap(next persistedTask, dest string) (*liveJob, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, id := range h.jobOrder {
		j := h.jobs[id]
		if j == nil {
			continue
		}
		j.mu.Lock()
		t := &j.task
		if t.Origin == nil || t.Origin.CallerPluginID != "kernel.bootstrap" || t.Origin.ArtifactKey != next.Origin.ArtifactKey ||
			!strings.HasPrefix(t.Origin.ArtifactKey, "bootstrap:") || t.NodeID != next.NodeID || t.DestPath != dest ||
			t.ExpectedSHA256 != next.ExpectedSHA256 || dlv1.DownloadTaskStatus(t.Status) != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_PAUSED {
			j.mu.Unlock()
			continue
		}
		old := *t
		t.ProxyID = next.ProxyID
		t.URL = next.URL
		t.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED)
		t.ErrorMessage = ""
		t.UpdatedAtUnixMs = next.UpdatedAtUnixMs
		j.mu.Unlock()
		if err := h.persistStateLocked(); err != nil {
			j.mu.Lock()
			j.task = old
			j.mu.Unlock()
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		h.tryDispatchLocked()
		return j, nil
	}
	return nil, nil
}
