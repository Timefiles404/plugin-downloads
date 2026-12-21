package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
)

func (h *Handler) tryDispatchLocked() {
	st, _ := h.store.Get()
	maxConc := int(clampU32(st.MaxConcurrentDownloads, 1, maxConcurrentClamp, defaultMaxConcurrent))

	for _, id := range h.jobOrder {
		if h.activeCount >= maxConc {
			break
		}
		j := h.jobs[id]
		if j == nil {
			continue
		}
		j.mu.Lock()
		if j.workerActive || dlv1.DownloadTaskStatus(j.task.Status) != dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_QUEUED {
			j.mu.Unlock()
			continue
		}
		j.workerActive = true
		j.gen++
		capturedGen := j.gen
		runCtx, cancel := context.WithCancel(context.Background())
		j.cancelRun = cancel
		j.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_ACTIVE)
		j.task.UpdatedAtUnixMs = time.Now().UnixMilli()
		j.mu.Unlock()

		h.activeCount++
		go h.executeJob(runCtx, j, capturedGen)
	}
}

func (h *Handler) executeJob(ctx context.Context, j *liveJob, capturedGen uint64) {
	defer func() {
		h.mu.Lock()
		j.mu.Lock()
		j.workerActive = false
		if j.cancelRun != nil {
			j.cancelRun()
			j.cancelRun = nil
		}
		j.mu.Unlock()
		h.activeCount = max(0, h.activeCount-1)
		h.persistStateLocked()
		h.tryDispatchLocked()
		h.mu.Unlock()
		h.bumpAndBroadcast()
	}()

	j.mu.Lock()
	sourceKind := dlv1.TransferSourceKind(j.task.SourceKind)
	direction := dlv1.TransferDirection(j.task.Direction)
	rawURL := j.task.URL
	destPath := j.task.DestPath
	proxyID := j.task.ProxyID
	requestedThreads := int(j.task.Threads)
	expectedSHA := j.task.ExpectedSHA256
	j.mu.Unlock()

	if sourceKind == dlv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEER {
		if direction == dlv1.TransferDirection_TRANSFER_DIRECTION_UPLOAD {
			h.executePeerUploadJob(ctx, j, capturedGen)
		} else {
			h.executePeerDownloadJob(ctx, j, capturedGen)
		}
		return
	}

	cli, err := h.buildHTTPClient(ctx, proxyID)
	if err != nil {
		h.finishJobError(j, capturedGen, err)
		return
	}
	if tr, ok := cli.Transport.(*http.Transport); ok {
		defer tr.CloseIdleConnections()
	}

	// 1. Probe live remote metadata (`ETag`, `Last-Modified`, `TotalBytes`, `Resumable`)
	probeInfo, probeErr := probeURLWithClient(ctx, cli, rawURL, uint32(requestedThreads))
	if probeErr != nil {
		h.finishJobError(j, capturedGen, probeErr)
		return
	}

	effectiveURL := firstNonEmptyStr(probeInfo.meta.GetFinalUrl(), rawURL)
	resumable := probeInfo.meta.GetResumable()
	totalBytes := probeInfo.meta.GetTotalBytes()

	// 2. Validate existing `.part.json` sidecar manifest (`ETag`, `Last-Modified`, `TotalBytes`).
	// If missing or mismatched (remote file changed!), wipe partial `.part*` files and restart cleanly from byte 0!
	manifestPath := destPath + ".part.json"
	manifest, hasManifest := loadMatchingManifest(manifestPath, rawURL, expectedSHA)
	if hasManifest && !validateResumeManifest(manifest, probeInfo) {
		cleanupPartFiles(destPath)
		j.downloaded.Store(0)
		j.lastSampleB.Store(0)
		hasManifest = false
	}

	if !hasManifest {
		// Ensure no unverified orphan `.part` / `.partN` remnants survive without a validated `.part.json` manifest.
		cleanupPartFiles(destPath)
		j.downloaded.Store(0)
		j.lastSampleB.Store(0)

		segmented := resumable && totalBytes >= segmentMinBytes && requestedThreads > 1
		manifest = partSidecarManifest{
			ExpectedSHA256: expectedSHA,
			URL:            rawURL,
			ETag:           probeInfo.etag,
			LastModified:   probeInfo.lastModified,
			TotalBytes:     totalBytes,
			Segmented:      segmented,
		}
		if segmented {
			base := totalBytes / int64(requestedThreads)
			for i := range requestedThreads {
				start := int64(i) * base
				end := start + base - 1
				if i == requestedThreads-1 {
					end = totalBytes - 1
				}
				manifest.Segments = append(manifest.Segments, partSegmentSpec{
					Index: i,
					Start: start,
					End:   end,
				})
			}
		}
		if wErr := writeSidecarManifest(manifestPath, manifest); wErr != nil {
			h.finishJobError(j, capturedGen, fmt.Errorf("persist sidecar manifest: %w", wErr))
			return
		}
	}

	actualThreads := uint32(1)
	if manifest.Segmented {
		actualThreads = uint32(len(manifest.Segments))
	}

	j.mu.Lock()
	if j.gen != capturedGen {
		j.mu.Unlock()
		return
	}
	j.task.FinalURL = effectiveURL
	j.task.Resumable = resumable
	j.task.TotalBytes = manifest.TotalBytes
	j.task.Threads = actualThreads
	j.mu.Unlock()
	h.bumpAndBroadcast()

	// 3. Download either multi-segmented or single-stream
	var dlErr error
	if manifest.Segmented && len(manifest.Segments) > 1 {
		dlErr = h.runSegmentedDownload(ctx, cli, j, effectiveURL, destPath, manifest)
	} else {
		dlErr = h.runSingleStreamDownload(ctx, cli, j, effectiveURL, destPath, resumable, manifest)
	}
	if dlErr != nil {
		if errors.Is(dlErr, context.Canceled) {
			return
		}
		h.finishJobError(j, capturedGen, dlErr)
		return
	}

	// 4. Assemble & verify optional SHA-256 + total byte count
	j.mu.Lock()
	if j.gen != capturedGen {
		j.mu.Unlock()
		return
	}
	j.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_ASSEMBLING)
	j.mu.Unlock()
	h.bumpAndBroadcast()

	assembledPart := destPath + ".part"
	if manifest.Segmented && len(manifest.Segments) > 1 {
		if err := concatSegments(destPath, assembledPart, manifest.Segments); err != nil {
			h.finishJobError(j, capturedGen, err)
			return
		}
	}

	finalSize := fileSize(assembledPart)
	if manifest.TotalBytes > 0 && finalSize != manifest.TotalBytes {
		cleanupPartFiles(destPath)
		h.finishJobError(j, capturedGen, fmt.Errorf("downloaded file size mismatch: got %d bytes, expected %d", finalSize, manifest.TotalBytes))
		return
	}

	if expectedSHA != "" {
		if err := verifyFileSHA256(assembledPart, expectedSHA); err != nil {
			_ = os.Remove(assembledPart)
			cleanupPartFiles(destPath)
			h.finishJobError(j, capturedGen, err)
			return
		}
	}

	if err := os.Rename(assembledPart, destPath); err != nil {
		_ = os.Remove(destPath)
		if rErr := os.Rename(assembledPart, destPath); rErr != nil {
			h.finishJobError(j, capturedGen, rErr)
			return
		}
	}
	_ = os.Remove(manifestPath)

	nowMs := time.Now().UnixMilli()
	j.mu.Lock()
	if j.gen == capturedGen {
		if finalSize >= 0 {
			j.downloaded.Store(finalSize)
			j.task.DownloadedBytes = finalSize
			if j.task.TotalBytes <= 0 {
				j.task.TotalBytes = finalSize
			}
		}
		j.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_COMPLETED)
		j.task.CompletedAtUnixMs = nowMs
		j.task.UpdatedAtUnixMs = nowMs
		j.ewmaSpeedBps.Store(0)
	}
	j.mu.Unlock()
}

func (h *Handler) finishJobError(j *liveJob, capturedGen uint64, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.gen != capturedGen {
		return
	}
	j.task.Status = int32(dlv1.DownloadTaskStatus_DOWNLOAD_TASK_STATUS_FAILED)
	j.task.ErrorMessage = err.Error()
	j.task.UpdatedAtUnixMs = time.Now().UnixMilli()
	j.ewmaSpeedBps.Store(0)
}
