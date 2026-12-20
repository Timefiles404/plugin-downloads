package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

func (h *Handler) runSegmentedDownload(
	ctx context.Context,
	cli *http.Client,
	j *liveJob,
	targetURL string,
	destPath string,
	manifest partSidecarManifest,
) error {
	segments := manifest.Segments
	var initialBytes int64
	for _, seg := range segments {
		partFile := fmt.Sprintf("%s.part%d", destPath, seg.Index)
		want := seg.End - seg.Start + 1
		sz := fileSize(partFile)
		if sz > want {
			// Corrupt oversized segment on disk: wipe and re-fetch cleanly
			_ = os.Remove(partFile)
			sz = 0
		}
		initialBytes += sz
	}
	j.downloaded.Store(initialBytes)
	j.lastSampleB.Store(initialBytes)

	segCtx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()

	errCh := make(chan error, len(segments))
	var wg sync.WaitGroup
	for _, seg := range segments {
		wg.Add(1)
		go func(sp partSegmentSpec) {
			defer wg.Done()
			if err := downloadOneSegment(segCtx, cli, j, targetURL, destPath, sp, manifest); err != nil {
				select {
				case errCh <- err:
				default:
				}
				cancelAll()
			}
		}(seg)
	}
	wg.Wait()
	close(errCh)
	if err, ok := <-errCh; ok {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return ctx.Err()
}

func downloadOneSegment(
	ctx context.Context,
	cli *http.Client,
	j *liveJob,
	targetURL string,
	destPath string,
	seg partSegmentSpec,
	manifest partSidecarManifest,
) error {
	partFile := fmt.Sprintf("%s.part%d", destPath, seg.Index)
	want := seg.End - seg.Start + 1

	var lastErr error
	for attempt := 0; attempt <= maxSegmentRetries; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt > 0 {
			backoff := min(time.Duration(1<<uint(attempt-1))*600*time.Millisecond, 8*time.Second)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}

		have := fileSize(partFile)
		if have > want {
			j.downloaded.Add(-have)
			_ = os.Remove(partFile)
			have = 0
		}
		if have == want {
			return nil
		}

		reqStart := seg.Start + have
		rem := want - have

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", "VantaloomDownloader/3.1")
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", reqStart, seg.End))

		resp, err := cli.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			_ = resp.Body.Close()
			if have > 0 {
				j.downloaded.Add(-have)
				_ = os.Remove(partFile)
			}
			return fmt.Errorf("segment %d failed with HTTP 416 Range Not Satisfiable (range %d-%d)", seg.Index, reqStart, seg.End)
		}
		if resp.StatusCode != http.StatusPartialContent {
			_ = resp.Body.Close()
			if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
				lastErr = fmt.Errorf("segment %d HTTP %d", seg.Index, resp.StatusCode)
				continue
			}
			return fmt.Errorf("server rejected Range request for segment %d (HTTP %d)", seg.Index, resp.StatusCode)
		}
		if err := validateResponseValidators(resp, reqStart, manifest); err != nil {
			_ = resp.Body.Close()
			return fmt.Errorf("segment %d resume validation failed: %w", seg.Index, err)
		}

		f, fErr := os.OpenFile(partFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if fErr != nil {
			_ = resp.Body.Close()
			return fErr
		}
		// Enforce `io.LimitReader(resp.Body, rem)` so misbehaving servers sending past `seg.End` can NEVER corrupt segment offsets!
		limitedBody := io.LimitReader(resp.Body, rem)
		buf := make([]byte, 64*1024)
		copyErr := copyCounting(ctx, f, limitedBody, buf, &j.downloaded)
		_ = f.Close()
		_ = resp.Body.Close()
		if copyErr == nil {
			curSize := fileSize(partFile)
			if curSize == want {
				return nil
			}
			lastErr = io.ErrUnexpectedEOF
			continue
		}
		if errors.Is(copyErr, context.Canceled) {
			return copyErr
		}
		lastErr = copyErr
	}
	return lastErr
}

func validateResponseValidators(resp *http.Response, expectedStart int64, manifest partSidecarManifest) error {
	if manifest.ETag != "" {
		if gotETag := strings.TrimSpace(resp.Header.Get("ETag")); gotETag != "" && gotETag != manifest.ETag {
			return fmt.Errorf("remote ETag changed mid-download (%s -> %s)", manifest.ETag, gotETag)
		}
	}
	if manifest.LastModified != "" {
		if gotLM := strings.TrimSpace(resp.Header.Get("Last-Modified")); gotLM != "" && gotLM != manifest.LastModified {
			return fmt.Errorf("remote Last-Modified changed mid-download (%s -> %s)", manifest.LastModified, gotLM)
		}
	}
	if cr := strings.TrimSpace(resp.Header.Get("Content-Range")); strings.HasPrefix(strings.ToLower(cr), "bytes ") {
		rest := strings.TrimSpace(cr[len("bytes "):])
		if slash := strings.IndexByte(rest, '/'); slash > 0 {
			rangePart := rest[:slash]
			totalPart := strings.TrimSpace(rest[slash+1:])
			if dash := strings.IndexByte(rangePart, '-'); dash > 0 {
				if actualStart, err := strconv.ParseInt(strings.TrimSpace(rangePart[:dash]), 10, 64); err == nil && actualStart != expectedStart {
					return fmt.Errorf("Content-Range start %d does not match requested offset %d", actualStart, expectedStart)
				}
			}
			if manifest.TotalBytes > 0 && totalPart != "*" {
				if actualTotal, err := strconv.ParseInt(totalPart, 10, 64); err == nil && actualTotal != manifest.TotalBytes {
					return fmt.Errorf("Content-Range total %d does not match expected %d", actualTotal, manifest.TotalBytes)
				}
			}
		}
	}
	return nil
}
