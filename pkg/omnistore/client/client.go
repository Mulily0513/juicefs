/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package client

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/juicedata/juicefs/pkg/omnistore/config"

	omnistore "omnistorage/sdk/go"

	"github.com/prometheus/client_golang/prometheus"
)

func Open(endpoint string, registerer prometheus.Registerer) (omnistore.NativeClient, uint64, error) {
	parsed, err := config.ParseEndpoint(endpoint)
	if err != nil {
		return nil, 0, err
	}
	connections := 0
	if value := os.Getenv("OMNISTORE_SDK_CONNECTIONS_PER_OSD"); value != "" {
		connections, err = strconv.Atoi(value)
		if err != nil || connections < 1 || connections > 64 {
			return nil, 0, fmt.Errorf("OMNISTORE_SDK_CONNECTIONS_PER_OSD must be between 1 and 64")
		}
	}
	slots := 0
	if value := os.Getenv("OMNISTORE_SDK_NATIVE_PAYLOAD_SLOTS"); value != "" {
		slots, err = strconv.Atoi(value)
		if err != nil || slots < 2 || slots > 32 {
			return nil, 0, fmt.Errorf("OMNISTORE_SDK_NATIVE_PAYLOAD_SLOTS must be between 2 and 32")
		}
	}
	client, err := omnistore.NewNative(omnistore.Config{
		Monitors: parsed.Monitors, PoolID: parsed.PoolID,
		RequestTimeout: 60 * time.Second, MaxRetries: 5,
		ConnectionsPerOSD: connections, NativePayloadSlots: slots, MetricsRegisterer: registerer,
		DataTransport: os.Getenv("OMNISTORE_SDK_DATA_TRANSPORT"),
	})
	return client, parsed.PoolID, err
}
