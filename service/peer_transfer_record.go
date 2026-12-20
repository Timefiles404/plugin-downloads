package service

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	"vantaloom.dev/sdk/go/node"
	"vantaloom.dev/sdk/go/transport"
)

func isValidPeerTransferTaskID(id string) bool {
	if len(id) < 5 || len(id) > 96 {
		return false
	}
	if !strings.HasPrefix(id, "xul-") && !strings.HasPrefix(id, "xdl-") {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
		if !ok {
			return false
		}
	}
	return true
}

// RecordPeerTransfer upserts an externally streamed cross-machine file transfer (such as `core.harness`
// `vantaloom_transfer_file` or `vtl fs cp`) into `builtin.downloads`'s unified transfer ledger so users can
// inspect active & completed uploads/downloads, peer identities, byte counts, and SHA-256 digests in one place.
// Restricted strictly to local internal system callers (`H-01`); remote peers and browser origins are rejected.
func (h *Handler) RecordPeerTransfer(
	_ context.Context,
	req *connect.Request[dlv1.RecordPeerTransferRequest],
) (*connect.Response[dlv1.RecordPeerTransferResponse], error) {
	hdr := req.Header()
	if strings.TrimSpace(hdr.Get(node.HeaderOriginNode)) != "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("RecordPeerTransfer forbids remote peer callers"))
	}
	if hdr.Get("Origin") != "" || hdr.Get("Sec-Fetch-Site") != "" || hdr.Get("Referer") != "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("RecordPeerTransfer forbids browser callers"))
	}
	if expectedTok := strings.TrimSpace(h.internalToken); expectedTok != "" {
		gotTok := strings.TrimSpace(hdr.Get(transport.InternalTokenHeader))
		if len(gotTok) != len(expectedTok) || subtle.ConstantTimeCompare([]byte(gotTok), []byte(expectedTok)) != 1 {
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New("RecordPeerTransfer requires valid internal plugin token"))
		}
	}

	in := req.Msg
	peerID := strings.TrimSpace(in.GetPeerNodeId())
	if peerID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("peer_node_id is required"))
	}

	if in.GetOrigin() != nil && strings.TrimSpace(in.GetOrigin().GetCallbackMetaJson()) != "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("RecordPeerTransfer forbids callback_meta_json"))
	}

	taskID := strings.TrimSpace(in.GetTaskId())
	if taskID == "" {
		var idBytes [5]byte
		_, _ = rand.Read(idBytes[:])
		if in.GetDirection() == dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD {
			taskID = "xul-" + hex.EncodeToString(idBytes[:])
		} else {
			taskID = "xdl-" + hex.EncodeToString(idBytes[:])
		}
	} else if !isValidPeerTransferTaskID(taskID) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("peer transfer task_id must start with xul- or xdl-"))
	}

	dir := in.GetDirection()
	if dir == dlv1.TransferDirection_TRANSFER_DIRECTION_UNSPECIFIED {
		dir = dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD
	}
	status := in.GetStatus()
	// Externally driven streams must never enter QUEUED (which would cause tryDispatchLocked to re-execute them).
	if status == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_UNSPECIFIED ||
		status == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED {
		status = dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_ACTIVE
	}

	srcPath := strings.TrimSpace(in.GetSourcePath())
	destPath := strings.TrimSpace(in.GetDestPath())
	remoteDest := strings.TrimSpace(in.GetRemoteDestPath())
	fname := strings.TrimSpace(in.GetFilename())
	if fname == "" {
		pick := firstNonEmptyStr(remoteDest, destPath, srcPath)
		fname = filepath.Base(strings.ReplaceAll(pick, "\\", "/"))
	}
	uriTarget := firstNonEmptyStr(remoteDest, destPath, srcPath, fname)
	machineURL := fmt.Sprintf("machine://%s/%s", peerID, strings.TrimLeft(strings.ReplaceAll(uriTarget, "\\", "/"), "/"))
	nowMs := time.Now().UnixMilli()

	h.mu.Lock()
	job := h.jobs[taskID]
	created := false
	if job == nil {
		pt := persistedTask{
			ID:              taskID,
			URL:             machineURL,
			Filename:        fname,
			DestPath:        firstNonEmptyStr(destPath, remoteDest),
			NodeID:          h.effectiveNodeID(),
			Threads:         1,
			Resumable:       false,
			TotalBytes:      in.GetTotalBytes(),
			DownloadedBytes: max(int64(0), in.GetDownloadedBytes()),
			Status:          int32(status),
			ErrorMessage:    strings.TrimSpace(in.GetErrorMessage()),
			Origin:          protoOriginToPersisted(in.GetOrigin()),
			CreatedAtUnixMs: nowMs,
			UpdatedAtUnixMs: nowMs,
			Direction:       int32(dir),
			SourceKind:      int32(dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER),
			PeerNodeID:      peerID,
			PeerNodeName:    firstNonEmptyStr(strings.TrimSpace(in.GetPeerNodeName()), peerID),
			SourcePath:      srcPath,
			RemoteDestPath:  remoteDest,
			ActualSHA256:    strings.ToLower(strings.TrimSpace(in.GetActualSha256())),
		}
		if status == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED {
			pt.CompletedAtUnixMs = nowMs
			if pt.ActualSHA256 != "" {
				pt.ExpectedSHA256 = pt.ActualSHA256
			}
		}
		job = &liveJob{task: pt}
		job.downloaded.Store(pt.DownloadedBytes)
		job.ewmaSpeedBps.Store(max(int64(0), in.GetSpeedBytesPerSec()))
		h.jobs[taskID] = job
		h.jobOrder = append(h.jobOrder, taskID)
		created = true
	} else {
		job.mu.Lock()
		hasCallback := job.task.Origin != nil && strings.TrimSpace(job.task.Origin.CallbackMetaJSON) != ""
		if job.task.SourceKind != int32(dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER) || hasCallback {
			job.mu.Unlock()
			h.mu.Unlock()
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("cannot overwrite non-peer or callback-bound download task"))
		}
		if in.GetTotalBytes() > 0 || job.task.TotalBytes == 0 {
			job.task.TotalBytes = in.GetTotalBytes()
		}
		dlBytes := max(int64(0), in.GetDownloadedBytes())
		if status == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED && job.task.TotalBytes > dlBytes {
			dlBytes = job.task.TotalBytes
		}
		job.downloaded.Store(dlBytes)
		job.task.DownloadedBytes = dlBytes
		job.ewmaSpeedBps.Store(max(int64(0), in.GetSpeedBytesPerSec()))
		job.task.Status = int32(status)
		job.task.UpdatedAtUnixMs = nowMs
		if destPath != "" {
			job.task.DestPath = destPath
		}
		if remoteDest != "" {
			job.task.RemoteDestPath = remoteDest
		}
		if sha := strings.ToLower(strings.TrimSpace(in.GetActualSha256())); sha != "" {
			job.task.ActualSHA256 = sha
			if job.task.ExpectedSHA256 == "" {
				job.task.ExpectedSHA256 = sha
			}
		}
		if status == dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED {
			job.task.CompletedAtUnixMs = nowMs
			job.task.ErrorMessage = ""
			job.ewmaSpeedBps.Store(0)
		} else if errMsg := strings.TrimSpace(in.GetErrorMessage()); errMsg != "" {
			job.task.ErrorMessage = errMsg
			job.ewmaSpeedBps.Store(0)
		}
		job.mu.Unlock()
	}

	if pErr := h.persistStateLocked(); pErr != nil {
		if created {
			delete(h.jobs, taskID)
			h.jobOrder = h.jobOrder[:len(h.jobOrder)-1]
		}
		h.mu.Unlock()
		return nil, connect.NewError(connect.CodeInternal, pErr)
	}
	outTask := h.jobToProto(job)
	h.mu.Unlock()
	h.bumpAndBroadcast()

	meta, _, _ := h.snapshotProto()
	return connect.NewResponse(&dlv1.RecordPeerTransferResponse{
		Resource: meta,
		Task:     outTask,
	}), nil
}
