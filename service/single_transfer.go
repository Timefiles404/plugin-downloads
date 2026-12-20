package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync/atomic"
	"time"
)

func (h *Handler) runSingleStreamDownload(
	ctx context.Context,
	cli *http.Client,
	j *liveJob,
	targetURL string,
	destPath string,
	resumable bool,
	manifest partSidecarManifest,
) error {
	partFile := destPath + ".part"
	restartedAfter416 := false
	var lastErr error

	for attempt := 0; attempt <= maxSegmentRetries; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * 800 * time.Millisecond):
			}
		}

		existing := int64(0)
		if resumable {
			existing = fileSize(partFile)
			if manifest.TotalBytes > 0 && existing > manifest.TotalBytes {
				_ = os.Remove(partFile)
				existing = 0
			}
			if manifest.TotalBytes > 0 && existing == manifest.TotalBytes {
				j.downloaded.Store(existing)
				j.lastSampleB.Store(existing)
				return nil
			}
		}
		j.downloaded.Store(existing)
		j.lastSampleB.Store(existing)

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", "VantaloomDownloader/3.1")
		if existing > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", existing))
		}

		resp, err := cli.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			_ = resp.Body.Close()
			// NEVER treat HTTP 416 as a completed download! Wipe stale `.part` and restart once cleanly from byte 0, or fail fast.
			_ = os.Remove(partFile)
			j.downloaded.Store(0)
			j.lastSampleB.Store(0)
			if existing > 0 && !restartedAfter416 {
				restartedAfter416 = true
				lastErr = errors.New("HTTP 416 Range Not Satisfiable")
				continue
			}
			return fmt.Errorf("download failed with HTTP 416 Range Not Satisfiable")
		}

		if resp.StatusCode >= 400 {
			_ = resp.Body.Close()
			if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
				lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
				continue
			}
			return fmt.Errorf("download failed with HTTP %d", resp.StatusCode)
		}

		flags := os.O_CREATE | os.O_WRONLY
		var expectedWriteLimit int64 = -1
		if existing > 0 && resp.StatusCode == http.StatusPartialContent {
			if vErr := validateResponseValidators(resp, existing, manifest); vErr != nil {
				_ = resp.Body.Close()
				_ = os.Remove(partFile)
				j.downloaded.Store(0)
				j.lastSampleB.Store(0)
				return vErr
			}
			flags |= os.O_APPEND
			if manifest.TotalBytes > 0 {
				expectedWriteLimit = manifest.TotalBytes - existing
			}
		} else {
			flags |= os.O_TRUNC
			existing = 0
			j.downloaded.Store(0)
			j.lastSampleB.Store(0)
			if manifest.TotalBytes > 0 {
				expectedWriteLimit = manifest.TotalBytes
			}
		}

		f, fErr := os.OpenFile(partFile, flags, 0o644)
		if fErr != nil {
			_ = resp.Body.Close()
			return fErr
		}
		var bodyReader io.Reader = resp.Body
		if expectedWriteLimit >= 0 {
			bodyReader = io.LimitReader(resp.Body, expectedWriteLimit)
		}
		buf := make([]byte, 64*1024)
		copyErr := copyCounting(ctx, f, bodyReader, buf, &j.downloaded)
		_ = f.Close()
		_ = resp.Body.Close()
		if copyErr == nil {
			if manifest.TotalBytes > 0 && fileSize(partFile) != manifest.TotalBytes {
				lastErr = io.ErrUnexpectedEOF
				continue
			}
			return nil
		}
		if errors.Is(copyErr, context.Canceled) {
			return copyErr
		}
		lastErr = copyErr
	}
	return lastErr
}

func copyCounting(ctx context.Context, dst io.Writer, src io.Reader, buf []byte, counter *atomic.Int64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, rErr := src.Read(buf)
		if n > 0 {
			wn, wErr := dst.Write(buf[:n])
			if wn > 0 {
				counter.Add(int64(wn))
			}
			if wErr != nil {
				return wErr
			}
		}
		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				return nil
			}
			return rErr
		}
	}
}
