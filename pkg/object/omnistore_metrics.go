/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package object

import (
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// The application owns the registry and HTTP lifecycle; the SDK only emits
// metrics. Opt-in diagnostics never modify JuiceFS's private global registry.
type omniSDKMetrics struct {
	registry *prometheus.Registry
	server   *http.Server
	listener net.Listener
}

func newOmniSDKMetrics(address string) (*omniSDKMetrics, error) {
	if address == "" {
		return nil, nil
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	registry := prometheus.NewRegistry()
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	m := &omniSDKMetrics{registry: registry, server: server, listener: listener}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Errorf("OmniStore SDK metrics server: %v", err)
		}
	}()
	logger.Infof("OmniStore SDK metrics listening on http://%s/metrics", listener.Addr())
	return m, nil
}

func (m *omniSDKMetrics) close() {
	_ = m.server.Close()
	// Close even if Serve has not yet registered the listener with Server.
	_ = m.listener.Close()
}
