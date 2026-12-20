package service

import (
	"context"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	dlv1 "vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1"
	npv1 "vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1"
)

type probedURLInfo struct {
	meta         *dlv1.ParsedUrlMetadata
	etag         string
	lastModified string
}

// resolveOutboundProxyURL resolves `rawProxyID` into an outbound HTTP proxy URL.
// FAIL-FAST & ZERO-LEAK CONTRACT:
//   - Returns `("", nil)` ONLY when no proxy / `"direct"` / `"none"` is requested, or `"default"` resolves to `Direct: true`.
//   - Whenever an explicit `ProxyId` (`!= ""` and `!= "direct"`) — OR `"default"` when a default proxy is configured in
//     `network-proxy` — fails resolution, times out, returns malformed proxy URL, or `proxyClient == nil`, it returns an
//     explicit error so the request aborts immediately without leaking direct traffic!
func (h *Handler) resolveOutboundProxyURL(ctx context.Context, rawProxyID string) (string, error) {
	pid := strings.TrimSpace(rawProxyID)
	if pid == "" || strings.EqualFold(pid, "direct") || strings.EqualFold(pid, "none") {
		return "", nil
	}

	if strings.Contains(pid, "://") {
		pu, err := url.Parse(pid)
		if err != nil || pu.Scheme == "" || pu.Host == "" {
			return "", fmt.Errorf("invalid explicit outbound proxy URL %q", pid)
		}
		return pu.String(), nil
	}

	if h.proxyClient == nil {
		if strings.EqualFold(pid, "default") {
			return "", nil
		}
		return "", fmt.Errorf("cannot resolve outbound proxy %q: network-proxy client is unavailable", pid)
	}

	pCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	res, err := h.proxyClient.ResolveLocalProxyEndpoint(pCtx, connect.NewRequest(&npv1.ResolveLocalProxyEndpointRequest{
		Target:  &commonv1.NodeTarget{NodeId: "local"},
		ProxyId: pid,
	}))
	if err != nil {
		return "", fmt.Errorf("failed to resolve outbound proxy %q: %w", pid, err)
	}
	if res.Msg.GetDirect() {
		if !strings.EqualFold(pid, "default") {
			return "", fmt.Errorf("explicit outbound proxy %q unexpectedly resolved to direct", pid)
		}
		return "", nil
	}
	rawEndpoint := strings.TrimSpace(res.Msg.GetHttpProxyUrl())
	if rawEndpoint == "" {
		return "", fmt.Errorf("outbound proxy %q resolved to empty endpoint URL", pid)
	}
	pu, uErr := url.Parse(rawEndpoint)
	if uErr != nil || pu.Scheme == "" || pu.Host == "" {
		return "", fmt.Errorf("outbound proxy %q returned invalid proxy URL %q", pid, rawEndpoint)
	}
	return pu.String(), nil
}

func (h *Handler) buildHTTPClient(ctx context.Context, proxyID string) (*http.Client, error) {
	proxyURL, err := h.resolveOutboundProxyURL(ctx, proxyID)
	if err != nil {
		return nil, err
	}

	var proxyFn func(*http.Request) (*url.URL, error) // Explicitly nil on direct (zero ambient env proxy leak!)
	if proxyURL != "" {
		pu, uErr := url.Parse(proxyURL)
		if uErr != nil || pu.Scheme == "" || pu.Host == "" {
			return nil, fmt.Errorf("invalid resolved outbound proxy URL %q", proxyURL)
		}
		proxyFn = http.ProxyURL(pu)
	}

	tr := &http.Transport{
		Proxy:                 proxyFn,
		ForceAttemptHTTP2:     true,
		MaxIdleConnsPerHost:   32,
		TLSHandshakeTimeout:   12 * time.Second,
		ResponseHeaderTimeout: 25 * time.Second,
		DialContext:           (&net.Dialer{Timeout: 12 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	}
	return &http.Client{Transport: tr}, nil
}

func (h *Handler) probeRemoteURL(ctx context.Context, rawURL, proxyID string, defThreads uint32) (*dlv1.ParsedUrlMetadata, error) {
	cli, err := h.buildHTTPClient(ctx, proxyID)
	if err != nil {
		return nil, err
	}
	if tr, ok := cli.Transport.(*http.Transport); ok {
		defer tr.CloseIdleConnections()
	}
	info, err := probeURLWithClient(ctx, cli, rawURL, defThreads)
	if err != nil {
		return nil, err
	}
	return info.meta, nil
}

func probeURLWithClient(ctx context.Context, cli *http.Client, rawURL string, defThreads uint32) (probedURLInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return probedURLInfo{}, err
	}
	req.Header.Set("User-Agent", "VantaloomDownloader/3.1")
	req.Header.Set("Range", "bytes=0-0")

	resp, err := cli.Do(req)
	if err != nil {
		return probedURLInfo{}, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode >= 400 {
		return probedURLInfo{}, fmt.Errorf("remote server returned HTTP %d", resp.StatusCode)
	}

	finalURL := rawURL
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}

	var resumable bool
	totalBytes := int64(-1)
	if resp.StatusCode == http.StatusPartialContent {
		resumable = true
		if cr := resp.Header.Get("Content-Range"); cr != "" {
			if slash := strings.LastIndex(cr, "/"); slash >= 0 {
				if parsedTotal, pErr := strconv.ParseInt(strings.TrimSpace(cr[slash+1:]), 10, 64); pErr == nil && parsedTotal >= 0 {
					totalBytes = parsedTotal
				}
			}
		}
	} else {
		resumable = strings.EqualFold(strings.TrimSpace(resp.Header.Get("Accept-Ranges")), "bytes")
		if resp.ContentLength >= 0 {
			totalBytes = resp.ContentLength
		}
	}

	var fname string
	if cd := resp.Header.Get("Content-Disposition"); cd != "" {
		if _, params, mErr := mime.ParseMediaType(cd); mErr == nil {
			fname = sanitizeFilename(firstNonEmptyStr(params["filename*"], params["filename"]))
		}
	}
	if fname == "" {
		if fu, uErr := url.Parse(finalURL); uErr == nil {
			fname = deriveFilenameFromURL(fu)
		}
	}
	if fname == "" {
		fname = "download.bin"
	}

	recThreads := uint32(1)
	if resumable && totalBytes >= segmentMinBytes {
		recThreads = clampU32(defThreads, 1, maxThreadsClamp, defaultThreads)
	}

	hint := "支持 HTTP Range 分段并发与暂停断点续传"
	if !resumable {
		hint = "服务器不支持 Range 断点续传（仅单线程流式下载，暂停后继续将重新开始）"
	} else if totalBytes > 0 && totalBytes < segmentMinBytes {
		hint = "文件较小，自动采用单连接下载并支持断点续传"
	}

	return probedURLInfo{
		meta: &dlv1.ParsedUrlMetadata{
			FinalUrl:           finalURL,
			SuggestedFilename:  fname,
			TotalBytes:         totalBytes,
			Resumable:          resumable,
			ContentType:        resp.Header.Get("Content-Type"),
			RecommendedThreads: recThreads,
			ServerHint:         hint,
		},
		etag:         strings.TrimSpace(resp.Header.Get("ETag")),
		lastModified: strings.TrimSpace(resp.Header.Get("Last-Modified")),
	}, nil
}
