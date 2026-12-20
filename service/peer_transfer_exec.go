package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	"vantaloom.dev/sdk/go/node"
)

// executePeerUploadJob pushes `j.task.SourcePath` to `j.task.PeerNodeID` with byte-exact `.vtlpart` breakpoint resume.
func (h *Handler) executePeerUploadJob(ctx context.Context, j *liveJob, capturedGen uint64) {
	j.mu.Lock()
	taskID := j.task.ID
	srcPath := j.task.SourcePath
	peerID := j.task.PeerNodeID
	remoteDest := j.task.RemoteDestPath
	expSHA := j.task.ExpectedSHA256
	mode := j.task.FileMode
	mtimeMs := j.task.MtimeUnixMs
	j.mu.Unlock()

	cli, err := h.remoteDownloadsClient(peerID)
	if err != nil {
		h.finishJobError(j, capturedGen, err)
		return
	}
	computedSHA, totalBytes, err := computeFileSHA256(srcPath)
	if err != nil {
		h.finishJobError(j, capturedGen, err)
		return
	}
	if expSHA != "" && !strings.EqualFold(expSHA, computedSHA) {
		h.finishJobError(j, capturedGen, fmt.Errorf("local source SHA-256 mismatch: expected %s, got %s", expSHA, computedSHA))
		return
	}

	j.mu.Lock()
	if j.gen != capturedGen {
		j.mu.Unlock()
		return
	}
	j.task.TotalBytes = totalBytes
	j.task.ExpectedSHA256 = computedSHA
	j.mu.Unlock()

	peerCtx := node.WithTargetNode(ctx, peerID)
	initRes, err := cli.InitPeerReceive(peerCtx, peerBulkReq(&dlv1.InitPeerReceiveRequest{
		TransferId:     taskID,
		DestPath:       remoteDest,
		TotalBytes:     totalBytes,
		ExpectedSha256: computedSHA,
		FileMode:       mode,
		MtimeUnixMs:    mtimeMs,
	}, peerID))
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		h.finishJobError(j, capturedGen, err)
		return
	}

	if initRes.Msg.GetAlreadyCompleted() {
		h.completePeerJob(j, capturedGen, totalBytes, initRes.Msg.GetActualSha256(), initRes.Msg.GetResolvedDestPath())
		return
	}

	resumeOffset := max(int64(0), initRes.Msg.GetCommittedOffset())
	j.downloaded.Store(resumeOffset)
	j.lastSampleB.Store(resumeOffset)
	h.bumpAndBroadcast()

	f, err := os.Open(srcPath)
	if err != nil {
		h.finishJobError(j, capturedGen, err)
		return
	}
	defer f.Close()
	if resumeOffset > 0 {
		if _, err := f.Seek(resumeOffset, io.SeekStart); err != nil {
			h.finishJobError(j, capturedGen, err)
			return
		}
	}

	curOff := resumeOffset
	buf := make([]byte, peerChunkMaxBytes)
	var finalResolved string
	var finalSHA string

	for curOff < totalBytes {
		if ctx.Err() != nil {
			return
		}
		n, rErr := f.Read(buf)
		if n == 0 && rErr != nil {
			h.finishJobError(j, capturedGen, rErr)
			return
		}
		isEOF := (curOff + int64(n)) == totalBytes
		chunkRes, wErr := cli.WritePeerReceiveChunk(peerCtx, peerBulkReq(&dlv1.WritePeerReceiveChunkRequest{
			TransferId:     taskID,
			Offset:         curOff,
			Data:           append([]byte(nil), buf[:n]...),
			Eof:            isEOF,
			ExpectedSha256: computedSHA,
		}, peerID))
		if wErr != nil {
			if errors.Is(wErr, context.Canceled) {
				return
			}
			h.finishJobError(j, capturedGen, wErr)
			return
		}
		curOff = chunkRes.Msg.GetCommittedOffset()
		j.downloaded.Store(curOff)
		if chunkRes.Msg.GetCompleted() {
			finalResolved = chunkRes.Msg.GetResolvedDestPath()
			finalSHA = chunkRes.Msg.GetActualSha256()
		}
	}
	h.completePeerJob(j, capturedGen, totalBytes, firstNonEmptyStr(finalSHA, computedSHA), finalResolved)
}

// executePeerDownloadJob pulls `j.task.SourcePath` from `j.task.PeerNodeID` with `.vtlpart` breakpoint resume.
func (h *Handler) executePeerDownloadJob(ctx context.Context, j *liveJob, capturedGen uint64) {
	j.mu.Lock()
	taskID := j.task.ID
	peerID := j.task.PeerNodeID
	remSrc := j.task.SourcePath
	destPath := j.task.DestPath
	expSHA := j.task.ExpectedSHA256
	j.mu.Unlock()

	cli, err := h.remoteDownloadsClient(peerID)
	if err != nil {
		h.finishJobError(j, capturedGen, err)
		return
	}

	partPath := destPath + ".vtlpart"
	manifestPath := destPath + ".vtlpart.json"
	if err := rejectIfSymlink(destPath); err != nil {
		h.finishJobError(j, capturedGen, err)
		return
	}
	if err := rejectIfSymlink(partPath); err != nil {
		h.finishJobError(j, capturedGen, err)
		return
	}

	var resumeOffset int64
	prevManifest, hasPrevM := loadPeerReceiveManifest(manifestPath)
	if hasPrevM && prevManifest.TransferID == taskID {
		if st, sErr := os.Lstat(partPath); sErr == nil && st.Mode().IsRegular() && (prevManifest.TotalBytes <= 0 || st.Size() <= prevManifest.TotalBytes) {
			resumeOffset = st.Size()
		}
	}

	for attempt := range 2 {
		if attempt > 0 {
			cleanupPartFiles(destPath)
			resumeOffset = 0
			hasPrevM = false
		}

		var outF *os.File
		if resumeOffset > 0 {
			outF, err = os.OpenFile(partPath, os.O_RDWR, 0o644)
			if err == nil {
				_, err = outF.Seek(resumeOffset, io.SeekStart)
			}
		}
		if outF == nil || err != nil {
			resumeOffset = 0
			outF, err = os.OpenFile(partPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
			if err != nil {
				h.finishJobError(j, capturedGen, err)
				return
			}
		}

		j.downloaded.Store(resumeOffset)
		j.lastSampleB.Store(resumeOffset)

		stream, sOpenErr := cli.ReadPeerFileChunk(node.WithTargetNode(ctx, peerID), peerBulkReq(&dlv1.ReadPeerFileChunkRequest{
			Target:     &commonv1.NodeTarget{NodeId: peerID},
			SourcePath: remSrc,
			Offset:     resumeOffset,
		}, peerID))
		if sOpenErr != nil {
			_ = outF.Close()
			if errors.Is(sOpenErr, context.Canceled) {
				return
			}
			if resumeOffset > 0 && attempt == 0 && connect.CodeOf(sOpenErr) == connect.CodeOutOfRange {
				continue
			}
			h.finishJobError(j, capturedGen, sOpenErr)
			return
		}

		curOff := resumeOffset
		var totalBytes int64 = -1
		var remoteSHA string
		var mtimeMs int64
		var sawEOF bool
		var restartFromZero bool
		firstFrame := true

		for stream.Receive() {
			msg := stream.Msg()
			totalBytes = msg.GetTotalBytes()
			mtimeMs = msg.GetMtimeUnixMs()
			if msg.GetFullSha256() != "" {
				remoteSHA = strings.ToLower(strings.TrimSpace(msg.GetFullSha256()))
			}
			if firstFrame {
				firstFrame = false
				if resumeOffset > 0 && hasPrevM && attempt == 0 {
					sizeChanged := prevManifest.TotalBytes > 0 && totalBytes != prevManifest.TotalBytes
					shaChanged := prevManifest.ExpectedSHA256 != "" && remoteSHA != "" && !strings.EqualFold(prevManifest.ExpectedSHA256, remoteSHA)
					mtimeChanged := prevManifest.MtimeUnixMs > 0 && mtimeMs > 0 && prevManifest.MtimeUnixMs != mtimeMs
					if sizeChanged || shaChanged || mtimeChanged {
						restartFromZero = true
						break
					}
				}
				_ = savePeerReceiveManifest(manifestPath, peerReceiveManifest{
					TransferID:     taskID,
					DestPath:       destPath,
					TotalBytes:     totalBytes,
					ExpectedSHA256: remoteSHA,
					MtimeUnixMs:    mtimeMs,
				})
				j.mu.Lock()
				if j.gen == capturedGen {
					j.task.TotalBytes = totalBytes
				}
				j.mu.Unlock()
				h.bumpAndBroadcast()
			}
			if msg.GetOffset() != curOff {
				_ = stream.Close()
				_ = outF.Close()
				h.finishJobError(j, capturedGen, fmt.Errorf("peer stream offset mismatch: got %d, want %d", msg.GetOffset(), curOff))
				return
			}
			if data := msg.GetData(); len(data) > 0 {
				n, wErr := outF.Write(data)
				if wErr != nil || n != len(data) {
					_ = stream.Close()
					_ = outF.Close()
					h.finishJobError(j, capturedGen, fmt.Errorf("write local .vtlpart failed: %w", wErr))
					return
				}
				curOff += int64(n)
				j.downloaded.Store(curOff)
			}
			if msg.GetEof() {
				sawEOF = true
				break
			}
		}
		streamErr := stream.Err()
		_ = stream.Close()
		if restartFromZero {
			_ = outF.Close()
			continue
		}
		if streamErr != nil {
			_ = outF.Close()
			if errors.Is(streamErr, context.Canceled) {
				return
			}
			if resumeOffset > 0 && attempt == 0 && connect.CodeOf(streamErr) == connect.CodeOutOfRange {
				continue
			}
			h.finishJobError(j, capturedGen, streamErr)
			return
		}
		if !sawEOF || (totalBytes >= 0 && curOff != totalBytes) {
			_ = outF.Close()
			if ctx.Err() != nil {
				return
			}
			h.finishJobError(j, capturedGen, errors.New("peer stream ended before EOF"))
			return
		}

		_ = outF.Sync()
		_ = outF.Close()

		actualSHA, _, shaErr := computeFileSHA256(partPath)
		if shaErr != nil {
			h.finishJobError(j, capturedGen, shaErr)
			return
		}
		checkSHA := firstNonEmptyStr(expSHA, remoteSHA)
		if checkSHA != "" && !strings.EqualFold(actualSHA, checkSHA) {
			cleanupPartFiles(destPath)
			h.finishJobError(j, capturedGen, fmt.Errorf("downloaded peer file SHA-256 mismatch: expected %s, got %s", checkSHA, actualSHA))
			return
		}

		if err := os.Rename(partPath, destPath); err != nil {
			_ = os.Remove(destPath)
			if rErr := os.Rename(partPath, destPath); rErr != nil {
				h.finishJobError(j, capturedGen, rErr)
				return
			}
		}
		_ = os.Remove(manifestPath)
		applySafePeerMtime(destPath, mtimeMs)
		h.completePeerJob(j, capturedGen, totalBytes, actualSHA, destPath)
		return
	}
}

func (h *Handler) completePeerJob(j *liveJob, capturedGen uint64, finalSize int64, actualSHA, resolvedDest string) {
	nowMs := time.Now().UnixMilli()
	j.mu.Lock()
	if j.gen == capturedGen {
		j.downloaded.Store(finalSize)
		j.task.DownloadedBytes = finalSize
		j.task.TotalBytes = finalSize
		j.task.ActualSHA256 = actualSHA
		if j.task.ExpectedSHA256 == "" {
			j.task.ExpectedSHA256 = actualSHA
		}
		if resolvedDest != "" {
			if dlv1.TransferDirection(j.task.Direction) == dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD {
				j.task.RemoteDestPath = resolvedDest
			} else {
				j.task.DestPath = resolvedDest
			}
		}
		j.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED)
		j.task.CompletedAtUnixMs = nowMs
		j.task.UpdatedAtUnixMs = nowMs
		j.ewmaSpeedBps.Store(0)
	}
	j.mu.Unlock()
}
