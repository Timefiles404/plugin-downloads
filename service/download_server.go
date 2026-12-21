package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1/downloadsv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1/network_proxyv1connect"
	"vantaloom.dev/sdk/go/config"
	"vantaloom.dev/sdk/go/node"
	"vantaloom.dev/sdk/go/transport"
)

type Handler struct {
	downloadsv1connect.UnimplementedDownloadsServiceHandler

	dataDir          string
	nodeID           string
	kernelURL        string
	internalToken    string
	callerPlugin     string
	internalHTTP     *http.Client
	remoteDlClientFn func(targetNode string) downloadsv1connect.DownloadsServiceClient
	proxyClient      network_proxyv1connect.NetworkProxyServiceClient
	store            *config.Store[persistedDownloadsState]

	mu          sync.Mutex
	jobs        map[string]*liveJob
	jobOrder    []string
	activeCount int
	rev         atomic.Uint64

	recvMu          sync.Mutex
	receives        map[string]*activePeerReceive
	activeDestPaths map[string]string

	watchMu  sync.Mutex
	watchers map[chan struct{}]struct{}

	closeOnce sync.Once
	closedCh  chan struct{}
}

func NewHandler(dataDir string, opts Options) (*Handler, error) {
	defDir := strings.TrimSpace(opts.DefaultDownloadDir)
	if defDir == "" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			defDir = filepath.Join(home, "Downloads", "Vantaloom")
		} else {
			defDir = filepath.Join(dataDir, "downloads")
		}
	}
	_ = os.MkdirAll(defDir, 0o755)

	store, err := config.OpenStore(filepath.Join(dataDir, "downloads-state.json"), persistedDownloadsState{
		DownloadDir:            defDir,
		MaxConcurrentDownloads: defaultMaxConcurrent,
		DefaultThreadsPerTask:  defaultThreads,
		DefaultProxyID:         "default",
		Tasks:                  []persistedTask{},
	})
	if err != nil {
		return nil, err
	}

	nID := strings.TrimSpace(opts.NodeID)
	if nID == "" {
		nID = node.LocalID
	}
	callerPlug := strings.TrimSpace(opts.CallerPlugin)
	if callerPlug == "" {
		callerPlug = "builtin.downloads"
	}
	st, rev := store.Get()
	h := &Handler{
		dataDir:          dataDir,
		nodeID:           nID,
		kernelURL:        strings.TrimRight(opts.KernelURL, "/"),
		internalToken:    strings.TrimSpace(opts.InternalToken),
		callerPlugin:     callerPlug,
		internalHTTP:     transport.NewH2CLoopbackClient(),
		remoteDlClientFn: opts.RemoteDownloadsClient,
		proxyClient:      opts.ProxyClient,
		store:            store,
		jobs:             make(map[string]*liveJob),
		receives:         make(map[string]*activePeerReceive),
		activeDestPaths:  make(map[string]string),
		watchers:         make(map[chan struct{}]struct{}),
		closedCh:         make(chan struct{}),
	}
	h.rev.Store(max(1, rev))

	changedOnBoot := false
	for _, pt := range st.Tasks {
		stEnum := dlv1.DownloadTaskStatus(pt.Status)
		if stEnum == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_ACTIVE ||
			stEnum == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED ||
			stEnum == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_ASSEMBLING {
			pt.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_PAUSED)
			changedOnBoot = true
		}
		j := &liveJob{task: pt}
		j.lastSampleB.Store(pt.DownloadedBytes)
		j.downloaded.Store(pt.DownloadedBytes)
		h.jobs[pt.ID] = j
		h.jobOrder = append(h.jobOrder, pt.ID)
	}
	if changedOnBoot {
		h.persistStateLocked()
	}

	go h.speedSamplerLoop()
	return h, nil
}

func (h *Handler) effectiveNodeID() string {
	if id := strings.TrimSpace(h.nodeID); id != "" {
		return id
	}
	return node.LocalID
}

func (h *Handler) Close() error {
	h.closeOnce.Do(func() {
		close(h.closedCh)
		h.mu.Lock()
		for _, j := range h.jobs {
			j.mu.Lock()
			j.gen++
			if j.cancelRun != nil {
				j.cancelRun()
				j.cancelRun = nil
			}
			j.mu.Unlock()
		}
		h.mu.Unlock()
		h.closeAllActiveReceives()
	})
	return nil
}

func (h *Handler) speedSamplerLoop() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-h.closedCh:
			return
		case <-ticker.C:
			h.mu.Lock()
			anyRunning := false
			for _, id := range h.jobOrder {
				j := h.jobs[id]
				if j == nil {
					continue
				}
				j.mu.Lock()
				st := dlv1.DownloadTaskStatus(j.task.Status)
				curB := j.downloaded.Load()
				j.task.DownloadedBytes = curB
				if st == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_ACTIVE {
					anyRunning = true
					delta := max(0, curB-j.lastSampleB.Load())
					instSpeed := delta * 2 // 500ms tick -> bytes/sec
					oldSpeed := j.ewmaSpeedBps.Load()
					var nextSpeed int64
					if oldSpeed == 0 {
						nextSpeed = instSpeed
					} else {
						nextSpeed = int64(0.3*float64(instSpeed) + 0.7*float64(oldSpeed))
					}
					j.ewmaSpeedBps.Store(nextSpeed)
					j.lastSampleB.Store(curB)
				} else {
					j.ewmaSpeedBps.Store(0)
					j.lastSampleB.Store(curB)
				}
				j.mu.Unlock()
			}
			h.mu.Unlock()
			if anyRunning {
				h.bumpAndBroadcast()
			}
		}
	}
}

func (h *Handler) bumpAndBroadcast() {
	h.rev.Add(1)
	h.watchMu.Lock()
	for ch := range h.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	h.watchMu.Unlock()
}

func (h *Handler) GetDownloadsSnapshot(
	_ context.Context,
	_ *connect.Request[dlv1.GetDownloadsSnapshotRequest],
) (*connect.Response[dlv1.GetDownloadsSnapshotResponse], error) {
	meta, cfg, tasks := h.snapshotProto()
	return connect.NewResponse(&dlv1.GetDownloadsSnapshotResponse{
		Resource: meta,
		Config:   cfg,
		Tasks:    tasks,
	}), nil
}

func (h *Handler) UpdateDownloadConfig(
	_ context.Context,
	req *connect.Request[dlv1.UpdateDownloadConfigRequest],
) (*connect.Response[dlv1.UpdateDownloadConfigResponse], error) {
	in := req.Msg
	_, _, err := h.store.Update(0, func(cur persistedDownloadsState) (persistedDownloadsState, error) {
		if in.DownloadDir != nil && strings.TrimSpace(in.GetDownloadDir()) != "" {
			dir := filepath.Clean(strings.TrimSpace(in.GetDownloadDir()))
			_ = os.MkdirAll(dir, 0o755)
			cur.DownloadDir = dir
		}
		if in.MaxConcurrentDownloads != nil {
			cur.MaxConcurrentDownloads = clampU32(in.GetMaxConcurrentDownloads(), 1, maxConcurrentClamp, defaultMaxConcurrent)
		}
		if in.DefaultThreadsPerTask != nil {
			cur.DefaultThreadsPerTask = clampU32(in.GetDefaultThreadsPerTask(), 1, maxThreadsClamp, defaultThreads)
		}
		if in.DefaultProxyId != nil {
			cur.DefaultProxyID = strings.TrimSpace(in.GetDefaultProxyId())
		}
		return cur, nil
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}

	h.mu.Lock()
	h.tryDispatchLocked()
	h.mu.Unlock()
	h.bumpAndBroadcast()

	meta, cfg, _ := h.snapshotProto()
	return connect.NewResponse(&dlv1.UpdateDownloadConfigResponse{
		Resource: meta,
		Config:   cfg,
	}), nil
}

func (h *Handler) ParseDownloadUrl(
	ctx context.Context,
	req *connect.Request[dlv1.ParseDownloadUrlRequest],
) (*connect.Response[dlv1.ParseDownloadUrlResponse], error) {
	rawURL := strings.TrimSpace(req.Msg.GetUrl())
	if rawURL == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("url is required"))
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid http(s) URL %q", rawURL))
	}

	st, _ := h.store.Get()
	proxyID := firstNonEmptyStr(req.Msg.GetProxyId(), st.DefaultProxyID)
	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	meta, err := h.probeRemoteURL(probeCtx, rawURL, proxyID, clampU32(st.DefaultThreadsPerTask, 1, maxThreadsClamp, defaultThreads))
	if err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	}
	return connect.NewResponse(&dlv1.ParseDownloadUrlResponse{
		Metadata: meta,
	}), nil
}

func (h *Handler) StartDownload(
	ctx context.Context,
	req *connect.Request[dlv1.StartDownloadRequest],
) (*connect.Response[dlv1.StartDownloadResponse], error) {
	in := req.Msg
	rawURL := strings.TrimSpace(in.GetUrl())
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid http(s) URL %q", rawURL))
	}

	st, _ := h.store.Get()
	proxyID := firstNonEmptyStr(in.GetProxyId(), st.DefaultProxyID)
	// Fail fast synchronously at StartDownload if an explicit proxy or configured default proxy cannot be resolved!
	if _, pErr := h.resolveOutboundProxyURL(ctx, proxyID); pErr != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, pErr)
	}

	destDir := strings.TrimSpace(in.GetDestDir())
	if destDir == "" {
		destDir = st.DownloadDir
	}
	destDir = filepath.Clean(destDir)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("cannot create download dir %q: %w", destDir, err))
	}

	fname := sanitizeFilename(in.GetFilename())
	if fname == "" {
		fname = deriveFilenameFromURL(u)
	}
	destPath := uniqueDestPath(destDir, fname)

	threads := in.GetThreads()
	if threads == 0 {
		threads = st.DefaultThreadsPerTask
	}
	threads = clampU32(threads, 1, maxThreadsClamp, defaultThreads)

	nodeID := h.effectiveNodeID()
	if in.GetMeta() != nil {
		if tNode := strings.TrimSpace(in.GetMeta().GetTargetNodeId()); tNode != "" && tNode != node.LocalID {
			nodeID = tNode
		}
	}

	var origin *persistedOrigin
	if in.GetOrigin() != nil && (in.GetOrigin().GetCallerPluginId() != "" || in.GetOrigin().GetArtifactKey() != "") {
		origin = &persistedOrigin{
			CallerPluginID:   strings.TrimSpace(in.GetOrigin().GetCallerPluginId()),
			CallerPluginName: strings.TrimSpace(in.GetOrigin().GetCallerPluginName()),
			ArtifactKey:      strings.TrimSpace(in.GetOrigin().GetArtifactKey()),
			CallbackMetaJSON: strings.TrimSpace(in.GetOrigin().GetCallbackMetaJson()),
			CallbackStatus:   "pending",
		}
	}

	nowMs := time.Now().UnixMilli()
	var idBytes [5]byte
	_, _ = rand.Read(idBytes[:])
	taskID := "dl-" + hex.EncodeToString(idBytes[:])

	pt := persistedTask{
		ID:              taskID,
		URL:             rawURL,
		Filename:        filepath.Base(destPath),
		DestPath:        destPath,
		NodeID:          nodeID,
		ProxyID:         proxyID,
		Threads:         threads,
		Resumable:       true,
		TotalBytes:      -1,
		Status:          int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED),
		ExpectedSHA256:  strings.ToLower(strings.TrimSpace(in.GetExpectedSha256())),
		Origin:          origin,
		CreatedAtUnixMs: nowMs,
		UpdatedAtUnixMs: nowMs,
	}

	if pt.Origin != nil && pt.Origin.CallerPluginID == "kernel.bootstrap" && len(pt.ExpectedSHA256) == 64 {
		if job, err := h.reuseBootstrap(pt, filepath.Join(destDir, fname)); err != nil {
			return nil, err
		} else if job != nil {
			h.bumpAndBroadcast()
			meta, _, _ := h.snapshotProto()
			return connect.NewResponse(&dlv1.StartDownloadResponse{Resource: meta, Task: h.jobToProto(job)}), nil
		}
	}
	job := &liveJob{task: pt}

	h.mu.Lock()
	h.jobs[taskID] = job
	h.jobOrder = append(h.jobOrder, taskID)
	if pErr := h.persistStateLocked(); pErr != nil {
		delete(h.jobs, taskID)
		h.jobOrder = h.jobOrder[:len(h.jobOrder)-1]
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeInternal, pErr)
	}
	h.tryDispatchLocked()
	h.mu.Unlock()
	h.bumpAndBroadcast()

	meta, _, _ := h.snapshotProto()
	return connect.NewResponse(&dlv1.StartDownloadResponse{
		Resource: meta,
		Task:     h.jobToProto(job),
	}), nil
}
