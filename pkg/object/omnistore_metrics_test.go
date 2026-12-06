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
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestOmniSDKMetricsOptional(t *testing.T) {
	m, err := newOmniSDKMetrics("")
	if err != nil || m != nil {
		t.Fatalf("disabled metrics: %v %v", m, err)
	}
	if m, err = newOmniSDKMetrics("invalid-address"); err == nil || m != nil {
		t.Fatalf("invalid address accepted: %v %v", m, err)
	}
}

func TestOmniSDKConnectionLimit(t *testing.T) {
	t.Setenv("OMNISTORE_SDK_METRICS_ADDR", "")
	for _, value := range []string{"-1", "0", "65", "unbounded"} {
		t.Setenv("OMNISTORE_SDK_CONNECTIONS_PER_OSD", value)
		if store, err := newOmniStore("omnistore://pool?pool-id=1&mon=127.0.0.1:3333", "", "", ""); err == nil {
			Shutdown(store)
			t.Fatalf("invalid connection limit %q accepted", value)
		}
	}
	for _, value := range []string{"", "1", "16", "64"} {
		t.Setenv("OMNISTORE_SDK_CONNECTIONS_PER_OSD", value)
		store, err := newOmniStore("omnistore://pool?pool-id=1&mon=127.0.0.1:3333", "", "", "")
		if err != nil {
			t.Fatal(err)
		}
		Shutdown(store)
	}
}

func TestOmniSDKMetricsRegistryAndShutdown(t *testing.T) {
	m, err := newOmniSDKMetrics("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.close)
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "omnistore_sdk_test_total", Help: "test"})
	m.registry.MustRegister(counter)
	counter.Inc()
	client := &http.Client{Timeout: time.Second}
	address := m.listener.Addr().String()
	response, err := client.Get("http://" + address + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || response.StatusCode != http.StatusOK || !strings.Contains(string(body), "omnistore_sdk_test_total 1") {
		t.Fatalf("scrape: status=%d body=%q err=%v", response.StatusCode, body, err)
	}
	store := &omnistoreStorage{client: newFakeOmniStore(), metrics: m}
	store.Shutdown()
	store.Shutdown()
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err == nil {
		conn.Close()
		t.Fatal("metrics listener survived adapter shutdown")
	}
}
