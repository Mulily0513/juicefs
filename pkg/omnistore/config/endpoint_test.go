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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseOmniPhysicalEndpoint(t *testing.T) {
	parsed, err := ParseEndpoint("omnistore://pool?pool-id=7&mon=first:3333,second:3333&mon=third:3333")
	require.NoError(t, err)
	require.Equal(t, Endpoint{PoolID: 7, Monitors: []string{"first:3333", "second:3333", "third:3333"}}, parsed)
	for _, endpoint := range []string{
		"pool?pool-id=7&mon=first:3333",
		"omnistore://?pool-id=7&mon=first:3333",
		"omnistore://pool/old-namespace?pool-id=7&mon=first:3333",
		"omnistore://user@pool?pool-id=7&mon=first:3333",
		"omnistore://pool?pool_id=7&mon=first:3333",
		"omnistore://pool?pool-id=7&pool-id=8&mon=first:3333",
		"omnistore://pool?pool-id=2147483648&mon=first:3333",
		"omnistore://pool?pool-id=0&mon=first:3333",
		"omnistore://pool?pool-id=7&mon=,%20",
	} {
		require.Error(t, ValidateEndpoint(endpoint), "%s", endpoint)
	}
}
