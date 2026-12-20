// Binary `vantaloom-plugin-downloads` implements `DownloadsService` (`builtin.downloads`):
//   - Multi-threaded HTTP Range segmented downloading with `.part.json` sidecar breakpoint persistence
//   - `Range: bytes=0-0` URL content probing (file size, `Content-Disposition` filename, resumability detection)
//   - Seamless proxy routing via `NetworkProxyService.ResolveLocalProxyEndpoint`
//   - Dynamic concurrent task queue, pause/resume/cancel/retry lifecycle, and deterministic plugin-triggered download state callbacks.
package main

import (
	"net/http"

	"vantaloom.dev/plugins/downloads/service"
	"vantaloom.dev/proto/gen/vantaloom/plugins/downloads/v1/downloadsv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1/network_proxyv1connect"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/transport"
)

func main() {
	plugin.Run("builtin.downloads", func(env plugin.RuntimeEnv, scope *plugin.Scope, mux *http.ServeMux) error {
		var proxyClient network_proxyv1connect.NetworkProxyServiceClient
		if env.KernelURL != "" {
			proxyClient = network_proxyv1connect.NewNetworkProxyServiceClient(
				env.CapabilityClient("network.proxy"),
				env.KernelURL,
				transport.DefaultConnectOptions()...,
			)
		}
		svc, err := service.NewHandler(env.DataDir, service.Options{
			NodeID:        env.EffectiveNodeID(),
			KernelURL:     env.KernelURL,
			InternalToken: env.InternalToken,
			CallerPlugin:  env.PluginID,
			ProxyClient:   proxyClient,
		})
		if err != nil {
			return err
		}
		scope.OnDispose(func() {
			_ = svc.Close()
		})
		path, h := downloadsv1connect.NewDownloadsServiceHandler(svc, transport.DefaultHandlerOptions()...)
		mux.Handle(path, h)
		return nil
	})
}
