package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1/downloadsv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1/network_proxyv1connect"
	"vantaloom.dev/sdk/go/fsutil"
	"vantaloom.dev/sdk/go/node"
)

const (
	segmentMinBytes      = 2 << 20 // 2 MiB threshold for multi-threaded Range segmentation
	defaultMaxConcurrent = 3
	defaultThreads       = 8
	maxThreadsClamp      = 16
	maxConcurrentClamp   = 10
	maxSegmentRetries    = 4
)

type Options struct {
	NodeID                string
	KernelURL             string
	InternalToken         string
	CallerPlugin          string
	DefaultDownloadDir    string
	ProxyClient           network_proxyv1connect.NetworkProxyServiceClient
	RemoteDownloadsClient func(targetNode string) downloadsv1connect.DownloadsServiceClient
}

type persistedOrigin struct {
	CallerPluginID   string `json:"callerPluginId,omitempty"`
	CallerPluginName string `json:"callerPluginName,omitempty"`
	ArtifactKey      string `json:"artifactKey,omitempty"`
	CallbackMetaJSON string `json:"callbackMetaJson,omitempty"`
	CallbackStatus   string `json:"callbackStatus,omitempty"`
	CallbackMessage  string `json:"callbackMessage,omitempty"`
}

type persistedTask struct {
	ID                string           `json:"id"`
	URL               string           `json:"url"`
	FinalURL          string           `json:"finalUrl,omitempty"`
	Filename          string           `json:"filename"`
	DestPath          string           `json:"destPath"`
	NodeID            string           `json:"nodeId,omitempty"`
	ProxyID           string           `json:"proxyId,omitempty"`
	Threads           uint32           `json:"threads"`
	Resumable         bool             `json:"resumable"`
	TotalBytes        int64            `json:"totalBytes"`
	DownloadedBytes   int64            `json:"downloadedBytes"`
	Status            int32            `json:"status"`
	ErrorMessage      string           `json:"errorMessage,omitempty"`
	ExpectedSHA256    string           `json:"expectedSha256,omitempty"`
	Origin            *persistedOrigin `json:"origin,omitempty"`
	CreatedAtUnixMs   int64            `json:"createdAtUnixMs"`
	UpdatedAtUnixMs   int64            `json:"updatedAtUnixMs"`
	CompletedAtUnixMs int64            `json:"completedAtUnixMs,omitempty"`
	Direction         int32            `json:"direction,omitempty"`
	SourceKind        int32            `json:"sourceKind,omitempty"`
	PeerNodeID        string           `json:"peerNodeId,omitempty"`
	PeerNodeName      string           `json:"peerNodeName,omitempty"`
	SourcePath        string           `json:"sourcePath,omitempty"`
	RemoteDestPath    string           `json:"remoteDestPath,omitempty"`
	ActualSHA256      string           `json:"actualSha256,omitempty"`
	FileMode          uint32           `json:"fileMode,omitempty"`
	MtimeUnixMs       int64            `json:"mtimeUnixMs,omitempty"`
}

type persistedDownloadsState struct {
	DownloadDir            string          `json:"downloadDir"`
	MaxConcurrentDownloads uint32          `json:"maxConcurrentDownloads"`
	DefaultThreadsPerTask  uint32          `json:"defaultThreadsPerTask"`
	DefaultProxyID         string          `json:"defaultProxyId,omitempty"`
	Tasks                  []persistedTask `json:"tasks"`
}

type partSegmentSpec struct {
	Index int   `json:"index"`
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

type partSidecarManifest struct {
	ExpectedSHA256 string            `json:"expectedSha256,omitempty"`
	URL            string            `json:"url"`
	ETag           string            `json:"etag,omitempty"`
	LastModified   string            `json:"lastModified,omitempty"`
	TotalBytes     int64             `json:"totalBytes"`
	Segmented      bool              `json:"segmented"`
	Segments       []partSegmentSpec `json:"segments,omitempty"`
}

type liveJob struct {
	mu           sync.Mutex
	task         persistedTask
	gen          uint64
	cancelRun    context.CancelFunc
	workerActive bool // remain true until the cancelled worker closes its files
	downloaded   atomic.Int64
	lastSampleB  atomic.Int64
	ewmaSpeedBps atomic.Int64
}

func (h *Handler) persistStateLocked() error {
	tasks := make([]persistedTask, 0, len(h.jobOrder))
	for _, id := range h.jobOrder {
		if j := h.jobs[id]; j != nil {
			j.mu.Lock()
			cp := j.task
			cp.DownloadedBytes = j.downloaded.Load()
			j.mu.Unlock()
			tasks = append(tasks, cp)
		}
	}
	_, _, err := h.store.Update(0, func(cur persistedDownloadsState) (persistedDownloadsState, error) {
		cur.Tasks = tasks
		return cur, nil
	})
	return err
}

func (h *Handler) snapshotProto() (*commonv1.ResourceMeta, *dlv1.DownloadConfig, []*dlv1.DownloadTask) {
	st, _ := h.store.Get()
	cfg := &dlv1.DownloadConfig{
		DownloadDir:            st.DownloadDir,
		MaxConcurrentDownloads: clampU32(st.MaxConcurrentDownloads, 1, maxConcurrentClamp, defaultMaxConcurrent),
		DefaultThreadsPerTask:  clampU32(st.DefaultThreadsPerTask, 1, maxThreadsClamp, defaultThreads),
		DefaultProxyId:         st.DefaultProxyID,
	}

	h.mu.Lock()
	tasks := make([]*dlv1.DownloadTask, 0, len(h.jobOrder))
	for i := len(h.jobOrder) - 1; i >= 0; i-- {
		if j := h.jobs[h.jobOrder[i]]; j != nil {
			tasks = append(tasks, h.jobToProto(j))
		}
	}
	h.mu.Unlock()

	meta := &commonv1.ResourceMeta{
		Revision:        h.rev.Load(),
		UpdatedAtUnixMs: time.Now().UnixMilli(),
		NodeId:          h.effectiveNodeID(),
	}
	return meta, cfg, tasks
}

func (h *Handler) jobToProto(j *liveJob) *dlv1.DownloadTask {
	j.mu.Lock()
	defer j.mu.Unlock()
	t := j.task
	taskNodeID := strings.TrimSpace(t.NodeID)
	if taskNodeID == "" || taskNodeID == node.LocalID {
		taskNodeID = h.effectiveNodeID()
	}
	dir := dlv1.TransferDirection(t.Direction)
	if dir == dlv1.TransferDirection_TRANSFER_DIRECTION_UNSPECIFIED {
		dir = dlv1.TransferDirection_TRANSFER_DIRECTION_DOWNLOAD
	}
	sk := dlv1.TransferSourceKind(t.SourceKind)
	if sk == dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_UNSPECIFIED {
		sk = dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_URL
	}
	out := &dlv1.DownloadTask{
		Id:                t.ID,
		Url:               t.URL,
		FinalUrl:          t.FinalURL,
		Filename:          t.Filename,
		DestPath:          t.DestPath,
		NodeId:            taskNodeID,
		ProxyId:           t.ProxyID,
		Threads:           t.Threads,
		Resumable:         t.Resumable,
		TotalBytes:        t.TotalBytes,
		DownloadedBytes:   j.downloaded.Load(),
		SpeedBytesPerSec:  j.ewmaSpeedBps.Load(),
		Status:            dlv1.DownloadTaskStatus(t.Status),
		ErrorMessage:      t.ErrorMessage,
		ExpectedSha256:    t.ExpectedSHA256,
		CreatedAtUnixMs:   t.CreatedAtUnixMs,
		UpdatedAtUnixMs:   t.UpdatedAtUnixMs,
		CompletedAtUnixMs: t.CompletedAtUnixMs,
		Direction:         dir,
		SourceKind:        sk,
		PeerNodeId:        t.PeerNodeID,
		PeerNodeName:      t.PeerNodeName,
		SourcePath:        t.SourcePath,
		RemoteDestPath:    t.RemoteDestPath,
		ActualSha256:      t.ActualSHA256,
	}
	if t.Origin != nil && (t.Origin.CallerPluginID != "" || t.Origin.ArtifactKey != "") {
		out.Origin = &dlv1.DownloadCallerOrigin{
			CallerPluginId:   t.Origin.CallerPluginID,
			CallerPluginName: t.Origin.CallerPluginName,
			ArtifactKey:      t.Origin.ArtifactKey,
			CallbackMetaJson: t.Origin.CallbackMetaJSON,
			CallbackStatus:   t.Origin.CallbackStatus,
			CallbackMessage:  t.Origin.CallbackMessage,
		}
	}
	return out
}

func loadSidecarManifest(manifestPath, expectedURL string) (partSidecarManifest, bool) {
	return loadMatchingManifest(manifestPath, expectedURL, "")
}
func loadMatchingManifest(manifestPath, expectedURL, expectedSHA string) (partSidecarManifest, bool) {
	rawM, err := os.ReadFile(manifestPath)
	if err != nil {
		return partSidecarManifest{}, false
	}
	var m partSidecarManifest
	if json.Unmarshal(rawM, &m) != nil || (m.ExpectedSHA256 != "" && m.ExpectedSHA256 != expectedSHA && expectedSHA != "") ||
		(m.URL != expectedURL && !(len(expectedSHA) == 64 && expectedSHA == m.ExpectedSHA256)) {
		return partSidecarManifest{}, false
	}
	return m, true
}

func writeSidecarManifest(manifestPath string, m partSidecarManifest) error {
	rawM, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return fsutil.AtomicWriteFile(manifestPath, rawM, false)
}

// validateResumeManifest checks persisted `.part.json` validator metadata (`ETag`, `Last-Modified`, `TotalBytes`,
// and `Resumable`) against the live remote URL probe before resuming partial `.part` / `.partN` files.
func validateResumeManifest(m partSidecarManifest, probe probedURLInfo) bool {
	if !probe.meta.GetResumable() {
		return false
	}
	if m.TotalBytes > 0 && probe.meta.GetTotalBytes() != m.TotalBytes {
		return false
	}
	if m.Segmented && m.TotalBytes <= 0 {
		return false
	}
	if m.ETag != "" && probe.etag != m.ETag {
		return false
	}
	if m.LastModified != "" && probe.lastModified != m.LastModified {
		return false
	}
	return true
}

func cleanupPartFiles(destPath string) {
	if destPath == "" {
		return
	}
	_ = os.Remove(destPath + ".part")
	_ = os.Remove(destPath + ".part.json")
	_ = os.Remove(destPath + ".vtlpart")
	_ = os.Remove(destPath + ".vtlpart.json")
	for i := range 32 {
		_ = os.Remove(fmt.Sprintf("%s.part%d", destPath, i))
	}
}

func deriveFilenameFromURL(u *url.URL) string {
	if u == nil {
		return "download.bin"
	}
	if qp := u.Query().Get("path"); qp != "" {
		if clean := sanitizeFilename(path.Base(strings.ReplaceAll(qp, "\\", "/"))); clean != "" {
			return clean
		}
	}
	base := path.Base(strings.TrimRight(u.Path, "/"))
	if base == "" || base == "." || base == "/" {
		return "download.bin"
	}
	if unesc, err := url.PathUnescape(base); err == nil {
		base = unesc
	}
	clean := sanitizeFilename(base)
	if clean == "" {
		return "download.bin"
	}
	return clean
}

func sanitizeFilename(name string) string {
	s := strings.TrimSpace(name)
	s = strings.TrimPrefix(s, "UTF-8''")
	s = strings.TrimPrefix(s, "utf-8''")
	if unesc, err := url.PathUnescape(s); err == nil {
		s = unesc
	}
	s = filepath.Base(strings.ReplaceAll(s, "\\", "/"))
	if s == "." || s == ".." || s == "/" || s == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range s {
		if r < 0x20 || strings.ContainsRune(`<>:"/\|?*`, r) {
			b.WriteByte('_')
		} else {
			b.WriteRune(r)
		}
	}
	return strings.Trim(b.String(), " .")
}

func uniqueDestPath(dir, filename string) string {
	cand := filepath.Join(dir, filename)
	if _, err := os.Stat(cand); os.IsNotExist(err) {
		if _, err2 := os.Stat(cand + ".part"); os.IsNotExist(err2) && os.IsNotExist(statErr(cand+".part.json")) {
			return cand
		}
	}
	ext := filepath.Ext(filename)
	stem := strings.TrimSuffix(filename, ext)
	if strings.HasSuffix(strings.ToLower(stem), ".tar") {
		ext = ".tar" + ext
		stem = filename[:len(filename)-len(ext)]
	}
	for i := 1; i < 1000; i++ {
		next := filepath.Join(dir, fmt.Sprintf("%s (%d)%s", stem, i, ext))
		if _, err := os.Stat(next); os.IsNotExist(err) && os.IsNotExist(statErr(next+".part")) {
			return next
		}
	}
	return filepath.Join(dir, fmt.Sprintf("%s-%d%s", stem, time.Now().UnixMilli(), ext))
}

func statErr(p string) error {
	_, err := os.Stat(p)
	return err
}

func fileSize(p string) int64 {
	st, err := os.Stat(p)
	if err != nil || st.IsDir() {
		return 0
	}
	return st.Size()
}

func clampU32(v, lo, hi, fallback uint32) uint32 {
	if v == 0 {
		return fallback
	}
	return min(hi, max(lo, v))
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
