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

package layout

import (
	"encoding/hex"
	"github.com/stretchr/testify/require"
	"syscall"
	"testing"
)

func TestPhysicalLayoutWireCompatibility(t *testing.T) {
	decode := func(value string) []byte {
		data, err := hex.DecodeString(value)
		require.NoError(t, err)
		return data
	}
	blockIDs := []uint64{0x0102030405060708, 42}
	blocks := decode("0102030405060708000000000000002a")
	got, status := EncodeBlocks(4097, 4096, blockIDs)
	require.Zero(t, status)
	require.Equal(t, blocks, got)
	ids, status := DecodeBlocks(blocks, 2)
	require.Zero(t, status)
	require.Equal(t, blockIDs, ids)
	_, status = DecodeBlocks(blocks[:len(blocks)-1], 2)
	require.Equal(t, syscall.EIO, status)
	_, status = DecodeBlocks(make([]byte, 8), 1)
	require.Equal(t, syscall.EIO, status)
	_, status = EncodeBlocks(4097, 4096, blockIDs[:1])
	require.Equal(t, syscall.EINVAL, status)

	pending := decode("000000000000000001616263")
	require.Equal(t, pending, EncodePending([]byte("abc")))
	data, ok := PendingPayload(pending)
	require.True(t, ok)
	require.Equal(t, []byte("abc"), data)
	_, ok = PendingPayload(pending[:9])
	require.False(t, ok)

	target := PendingAlias{SliceID: 0x0102030405060708, Size: 16, Offset: 4}
	alias := decode("00000000000000000201020304050607080000001000000004")
	require.Equal(t, alias, EncodeAlias(target))
	gotTarget, ok := DecodeAlias(alias, 12)
	require.True(t, ok)
	require.Equal(t, target, gotTarget)
	_, ok = PendingPayload(alias)
	require.False(t, ok)
	_, ok = DecodeAlias(alias, 13)
	require.False(t, ok)
	target.SliceID = 0
	_, ok = DecodeAlias(EncodeAlias(target), 12)
	require.False(t, ok)
}
