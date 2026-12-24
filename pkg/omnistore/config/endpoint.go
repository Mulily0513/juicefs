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

package config

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

const PendingMaxFileSize = 64 << 10

type Endpoint struct {
	Monitors []string
	PoolID   uint64
}

func ValidateEndpoint(endpoint string) error {
	_, err := ParseEndpoint(endpoint)
	return err
}

func ParseEndpoint(endpoint string) (Endpoint, error) {
	uri, err := url.Parse(endpoint)
	if err != nil || uri.Scheme != "omnistore" || uri.Host == "" || uri.User != nil || uri.Path != "" || uri.Fragment != "" {
		return Endpoint{}, fmt.Errorf("physical Omni storage requires omnistore://pool?pool-id=<id>&mon=<address> without credentials or a key prefix")
	}
	query, err := url.ParseQuery(uri.RawQuery)
	if err != nil {
		return Endpoint{}, fmt.Errorf("invalid physical Omni endpoint query")
	}
	if len(query["pool-id"]) != 1 || len(query) != 2 || len(query["mon"]) == 0 {
		return Endpoint{}, fmt.Errorf("physical Omni endpoint requires a single pool-id and one or more mon addresses")
	}
	poolValue := query.Get("pool-id")
	poolID, err := strconv.ParseUint(poolValue, 10, 31)
	if err != nil || poolID == 0 {
		return Endpoint{}, fmt.Errorf("invalid omnistore pool-id %q", poolValue)
	}
	var monitors []string
	for _, value := range query["mon"] {
		for _, monitor := range strings.Split(value, ",") {
			if monitor = strings.TrimSpace(monitor); monitor != "" {
				monitors = append(monitors, monitor)
			}
		}
	}
	if len(monitors) == 0 {
		return Endpoint{}, fmt.Errorf("physical Omni endpoint requires at least one monitor address")
	}
	return Endpoint{PoolID: poolID, Monitors: monitors}, nil
}
