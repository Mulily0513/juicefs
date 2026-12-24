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
	"testing"

	omnistore "omnistorage/sdk/go"

	"github.com/stretchr/testify/require"
)

func TestRejectInvalidTransport(t *testing.T) {
	const endpoint = "omnistore://pool?pool-id=7&mon=127.0.0.1:3333"
	t.Setenv("OMNISTORE_SDK_DATA_TRANSPORT", "unknown")
	client, _, err := Open(endpoint, nil)
	require.ErrorIs(t, err, omnistore.ErrInvalidArgument)
	require.Nil(t, client)
}
