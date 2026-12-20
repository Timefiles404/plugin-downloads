package service

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
)

func (h *Handler) ControlDownload(
	_ context.Context,
	req *connect.Request[dlv1.ControlDownloadRequest],
) (*connect.Response[dlv1.ControlDownloadResponse], error) {
	id := strings.TrimSpace(req.Msg.GetTaskId())
	action := strings.ToLower(strings.TrimSpace(req.Msg.GetAction()))

	h.mu.Lock()
	job := h.jobs[id]
	if job == nil {
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("download task %q not found", id))
	}

	nowMs := time.Now().UnixMilli()
	removed := false

	switch action {
	case "pause":
		job.mu.Lock()
		st := dlv1.DownloadTaskStatus(job.task.Status)
		if st == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_ACTIVE || st == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED {
			job.gen++
			if job.cancelRun != nil {
				job.cancelRun()
				job.cancelRun = nil
			}
			job.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_PAUSED)
			job.task.UpdatedAtUnixMs = nowMs
			job.ewmaSpeedBps.Store(0)
		}
		job.mu.Unlock()

	case "resume", "retry":
		job.mu.Lock()
		st := dlv1.DownloadTaskStatus(job.task.Status)
		if st == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_PAUSED ||
			st == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_FAILED ||
			st == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_CANCELLED {
			if st == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_CANCELLED || !job.task.Resumable {
				isPeerUp := dlv1.TransferSourceKind(job.task.SourceKind) == dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER &&
					dlv1.TransferDirection(job.task.Direction) == dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD
				if !isPeerUp {
					cleanupPartFiles(job.task.DestPath)
				}
				job.downloaded.Store(0)
				job.task.DownloadedBytes = 0
			}
			job.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED)
			job.task.ErrorMessage = ""
			job.task.UpdatedAtUnixMs = nowMs
		}
		job.mu.Unlock()

	case "cancel":
		job.mu.Lock()
		job.gen++
		if job.cancelRun != nil {
			job.cancelRun()
			job.cancelRun = nil
		}
		dest := job.task.DestPath
		isPeerUpload := dlv1.TransferSourceKind(job.task.SourceKind) == dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER &&
			dlv1.TransferDirection(job.task.Direction) == dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD
		peerID := job.task.PeerNodeID
		job.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_CANCELLED)
		job.task.UpdatedAtUnixMs = nowMs
		job.ewmaSpeedBps.Store(0)
		job.mu.Unlock()
		if isPeerUpload {
			h.abortRemotePeerReceiveAsync(peerID, id)
		} else {
			cleanupPartFiles(dest)
		}

	case "remove":
		job.mu.Lock()
		job.gen++
		if job.cancelRun != nil {
			job.cancelRun()
			job.cancelRun = nil
		}
		dest := job.task.DestPath
		wasCompleted := dlv1.DownloadTaskStatus(job.task.Status) == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED
		isPeerUpload := dlv1.TransferSourceKind(job.task.SourceKind) == dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER &&
			dlv1.TransferDirection(job.task.Direction) == dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD
		peerID := job.task.PeerNodeID
		job.mu.Unlock()
		if isPeerUpload {
			if !wasCompleted {
				h.abortRemotePeerReceiveAsync(peerID, id)
			}
		} else {
			cleanupPartFiles(dest)
			if req.Msg.GetDeleteFile() && dest != "" {
				_ = os.Remove(dest)
			}
		}
		delete(h.jobs, id)
		if idx := slices.Index(h.jobOrder, id); idx >= 0 {
			h.jobOrder = slices.Delete(h.jobOrder, idx, idx+1)
		}
		removed = true

	default:
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("unknown action %q", action))
	}

	pErr := h.persistStateLocked()
	h.tryDispatchLocked()
	h.mu.Unlock()
	if pErr != nil {
		return nil, connect.NewError(connect.CodeInternal, pErr)
	}
	h.bumpAndBroadcast()

	meta, _, _ := h.snapshotProto()
	var protoTask *dlv1.DownloadTask
	if !removed {
		protoTask = h.jobToProto(job)
	}
	return connect.NewResponse(&dlv1.ControlDownloadResponse{
		Resource: meta,
		Task:     protoTask,
		Removed:  removed,
	}), nil
}

func (h *Handler) ReportCallbackResult(
	_ context.Context,
	req *connect.Request[dlv1.ReportCallbackResultRequest],
) (*connect.Response[dlv1.ReportCallbackResultResponse], error) {
	id := strings.TrimSpace(req.Msg.GetTaskId())
	h.mu.Lock()
	job := h.jobs[id]
	if job == nil {
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("download task %q not found", id))
	}
	job.mu.Lock()
	if job.task.Origin == nil {
		job.task.Origin = &persistedOrigin{}
	}
	job.task.Origin.CallbackStatus = strings.TrimSpace(req.Msg.GetCallbackStatus())
	job.task.Origin.CallbackMessage = strings.TrimSpace(req.Msg.GetCallbackMessage())
	job.task.UpdatedAtUnixMs = time.Now().UnixMilli()
	job.mu.Unlock()
	pErr := h.persistStateLocked()
	h.mu.Unlock()
	if pErr != nil {
		return nil, connect.NewError(connect.CodeInternal, pErr)
	}
	h.bumpAndBroadcast()

	meta, _, _ := h.snapshotProto()
	return connect.NewResponse(&dlv1.ReportCallbackResultResponse{
		Resource: meta,
		Task:     h.jobToProto(job),
	}), nil
}

func (h *Handler) WatchDownloads(
	ctx context.Context,
	_ *connect.Request[dlv1.WatchDownloadsRequest],
	stream *connect.ServerStream[dlv1.WatchDownloadsResponse],
) error {
	ch := make(chan struct{}, 1)
	h.watchMu.Lock()
	h.watchers[ch] = struct{}{}
	h.watchMu.Unlock()
	defer func() {
		h.watchMu.Lock()
		delete(h.watchers, ch)
		h.watchMu.Unlock()
	}()

	meta, cfg, tasks := h.snapshotProto()
	if err := stream.Send(&dlv1.WatchDownloadsResponse{
		Resource: meta,
		Config:   cfg,
		Tasks:    tasks,
	}); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-h.closedCh:
			return nil
		case <-ch:
			m, c, t := h.snapshotProto()
			if err := stream.Send(&dlv1.WatchDownloadsResponse{
				Resource: m,
				Config:   c,
				Tasks:    t,
			}); err != nil {
				return err
			}
		}
	}
}
