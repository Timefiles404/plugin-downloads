package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1/downloadsv1connect"
	"vantaloom.dev/sdk/go/node"
	"vantaloom.dev/sdk/go/transport"
)

func (h *Handler) remoteDownloadsClient(peerNodeID string) (downloadsv1connect.DownloadsServiceClient, error) {
	if h.remoteDlClientFn != nil {
		if cli := h.remoteDlClientFn(peerNodeID); cli != nil {
			return cli, nil
		}
	}
	if h.kernelURL == "" {
		return nil, errors.New("kernel gateway URL unavailable for cross-machine transfer")
	}
	hc := transport.CapabilityHTTPClient(h.internalHTTP, "", h.internalToken, h.callerPlugin)
	return downloadsv1connect.NewDownloadsServiceClient(hc, h.kernelURL, transport.DefaultConnectOptions()...), nil
}

func peerBulkReq[T any](msg *T, peerNodeID string) *connect.Request[T] {
	req := connect.NewRequest(msg)
	req.Header().Set(node.HeaderTargetNode, peerNodeID)
	req.Header().Set(node.HeaderQosTier, strconv.Itoa(int(commonv1.QosTier_QOS_TIER_P3_BULK)))
	return req
}

func (h *Handler) abortRemotePeerReceiveAsync(peerNodeID, transferID string) {
	if strings.TrimSpace(peerNodeID) == "" || strings.TrimSpace(transferID) == "" {
		return
	}
	cli, err := h.remoteDownloadsClient(peerNodeID)
	if err != nil || cli == nil {
		return
	}
	go func() {
		aCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		_, _ = cli.AbortPeerReceive(aCtx, peerBulkReq(&dlv1.AbortPeerReceiveRequest{TransferId: transferID}, peerNodeID))
	}()
}

func protoOriginToPersisted(in *dlv1.DownloadCallerOrigin) *persistedOrigin {
	if in == nil || (in.GetCallerPluginId() == "" && in.GetArtifactKey() == "") {
		return nil
	}
	return &persistedOrigin{
		CallerPluginID:   strings.TrimSpace(in.GetCallerPluginId()),
		CallerPluginName: strings.TrimSpace(in.GetCallerPluginName()),
		ArtifactKey:      strings.TrimSpace(in.GetArtifactKey()),
		CallbackMetaJSON: strings.TrimSpace(in.GetCallbackMetaJson()),
		CallbackStatus:   "pending",
	}
}

func (h *Handler) awaitJobTerminal(ctx context.Context, taskID string) (*dlv1.DownloadTask, error) {
	ch := make(chan struct{}, 1)
	h.watchMu.Lock()
	h.watchers[ch] = struct{}{}
	h.watchMu.Unlock()
	defer func() {
		h.watchMu.Lock()
		delete(h.watchers, ch)
		h.watchMu.Unlock()
	}()

	for {
		h.mu.Lock()
		j := h.jobs[taskID]
		var protoTask *dlv1.DownloadTask
		if j != nil {
			protoTask = h.jobToProto(j)
		}
		h.mu.Unlock()
		if protoTask == nil {
			return nil, errors.New("transfer task removed while awaiting completion")
		}
		switch protoTask.GetStatus() {
		case dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED:
			return protoTask, nil
		case dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_FAILED:
			return protoTask, errors.New(firstNonEmptyStr(protoTask.GetErrorMessage(), "peer transfer failed"))
		case dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_CANCELLED:
			return protoTask, errors.New("peer transfer cancelled")
		}
		select {
		case <-ctx.Done():
			return protoTask, ctx.Err()
		case <-h.closedCh:
			return protoTask, errors.New("downloads service closed")
		case <-ch:
		}
	}
}

func (h *Handler) StartPeerUpload(ctx context.Context, req *connect.Request[dlv1.StartPeerUploadRequest]) (*connect.Response[dlv1.StartPeerUploadResponse], error) {
	in := req.Msg
	srcPath := filepath.Clean(strings.TrimSpace(in.GetLocalSourcePath()))
	peerID := strings.TrimSpace(in.GetTargetNodeId())
	if srcPath == "" || peerID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("local_source_path and target_node_id are required"))
	}
	if node.IsLocal(peerID, h.effectiveNodeID()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("target_node_id must be a remote machine"))
	}
	st, err := os.Stat(srcPath)
	if err != nil {
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("local source file not found: %w", err))
	}
	if st.IsDir() {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("local_source_path must be a file, not a directory"))
	}

	remoteDest := strings.TrimSpace(in.GetRemoteDestPath())
	if remoteDest == "" {
		remoteDest = filepath.Base(srcPath)
	}
	mode := in.GetFileMode()
	if mode == 0 {
		mode = uint32(st.Mode().Perm())
	}
	mtimeMs := in.GetMtimeUnixMs()
	if mtimeMs == 0 {
		mtimeMs = st.ModTime().UnixMilli()
	}

	nowMs := time.Now().UnixMilli()
	var idBytes [5]byte
	_, _ = rand.Read(idBytes[:])
	taskID := "ul-" + hex.EncodeToString(idBytes[:])

	pt := persistedTask{
		ID:              taskID,
		URL:             fmt.Sprintf("machine://%s/%s", peerID, strings.TrimLeft(strings.ReplaceAll(remoteDest, "\\", "/"), "/")),
		Filename:        filepath.Base(srcPath),
		DestPath:        remoteDest,
		NodeID:          h.effectiveNodeID(),
		Threads:         1,
		Resumable:       true,
		TotalBytes:      st.Size(),
		Status:          int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED),
		ExpectedSHA256:  strings.ToLower(strings.TrimSpace(in.GetExpectedSha256())),
		Origin:          protoOriginToPersisted(in.GetOrigin()),
		CreatedAtUnixMs: nowMs,
		UpdatedAtUnixMs: nowMs,
		Direction:       int32(dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD),
		SourceKind:      int32(dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER),
		PeerNodeID:      peerID,
		PeerNodeName:    firstNonEmptyStr(in.GetTargetNodeName(), peerID),
		SourcePath:      srcPath,
		RemoteDestPath:  remoteDest,
		FileMode:        mode,
		MtimeUnixMs:     mtimeMs,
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

	outTask := h.jobToProto(job)
	if in.GetWaitForCompletion() {
		finalTask, wErr := h.awaitJobTerminal(ctx, taskID)
		if wErr != nil {
			return nil, connect.NewError(connect.CodeAborted, wErr)
		}
		outTask = finalTask
	}
	meta, _, _ := h.snapshotProto()
	return connect.NewResponse(&dlv1.StartPeerUploadResponse{
		Resource: meta,
		Task:     outTask,
	}), nil
}

func (h *Handler) StartPeerDownload(ctx context.Context, req *connect.Request[dlv1.StartPeerDownloadRequest]) (*connect.Response[dlv1.StartPeerDownloadResponse], error) {
	in := req.Msg
	peerID := strings.TrimSpace(in.GetSourceNodeId())
	remSrc := strings.TrimSpace(in.GetRemoteSourcePath())
	if peerID == "" || remSrc == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("source_node_id and remote_source_path are required"))
	}
	if node.IsLocal(peerID, h.effectiveNodeID()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("source_node_id must be a remote machine"))
	}

	st, _ := h.store.Get()
	localDest := strings.TrimSpace(in.GetLocalDestPath())
	if localDest == "" {
		fname := sanitizeFilename(filepath.Base(strings.ReplaceAll(remSrc, "\\", "/")))
		if fname == "" {
			fname = "peer-file.bin"
		}
		_ = os.MkdirAll(st.DownloadDir, 0o755)
		localDest = uniqueDestPath(st.DownloadDir, fname)
	} else {
		localDest = filepath.Clean(localDest)
		if dSt, dErr := os.Stat(localDest); dErr == nil && dSt.IsDir() {
			fname := sanitizeFilename(filepath.Base(strings.ReplaceAll(remSrc, "\\", "/")))
			if fname == "" {
				fname = "peer-file.bin"
			}
			localDest = filepath.Join(localDest, fname)
		}
		if err := os.MkdirAll(filepath.Dir(localDest), 0o755); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}

	nowMs := time.Now().UnixMilli()
	var idBytes [5]byte
	_, _ = rand.Read(idBytes[:])
	taskID := "pdl-" + hex.EncodeToString(idBytes[:])

	pt := persistedTask{
		ID:              taskID,
		URL:             fmt.Sprintf("machine://%s/%s", peerID, strings.TrimLeft(strings.ReplaceAll(remSrc, "\\", "/"), "/")),
		Filename:        filepath.Base(localDest),
		DestPath:        localDest,
		NodeID:          h.effectiveNodeID(),
		Threads:         1,
		Resumable:       true,
		TotalBytes:      -1,
		Status:          int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED),
		ExpectedSHA256:  strings.ToLower(strings.TrimSpace(in.GetExpectedSha256())),
		Origin:          protoOriginToPersisted(in.GetOrigin()),
		CreatedAtUnixMs: nowMs,
		UpdatedAtUnixMs: nowMs,
		Direction:       int32(dlv1.TransferDirection_TRANSFER_DIRECTION_DOWNLOAD),
		SourceKind:      int32(dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER),
		PeerNodeID:      peerID,
		PeerNodeName:    firstNonEmptyStr(in.GetSourceNodeName(), peerID),
		SourcePath:      remSrc,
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

	outTask := h.jobToProto(job)
	if in.GetWaitForCompletion() {
		finalTask, wErr := h.awaitJobTerminal(ctx, taskID)
		if wErr != nil {
			return nil, connect.NewError(connect.CodeAborted, wErr)
		}
		outTask = finalTask
	}
	meta, _, _ := h.snapshotProto()
	return connect.NewResponse(&dlv1.StartPeerDownloadResponse{
		Resource: meta,
		Task:     outTask,
	}), nil
}
