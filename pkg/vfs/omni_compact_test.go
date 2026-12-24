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

package vfs

import (
	"bytes"
	"context"
	"sync"
	"syscall"
	"testing"

	omnistore "omnistorage/sdk/go"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"github.com/stretchr/testify/require"
)

type compactOmniClient struct {
	omnistore.NativeClient
	mu      sync.Mutex
	objects map[omnistore.ChunkID][]byte
	failPut bool
}

func (client *compactOmniClient) PutChunk(_ context.Context, pool uint64, data []byte) (omnistore.NativeChunkRef, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.failPut {
		return omnistore.NativeChunkRef{}, syscall.EIO
	}
	id := omnistore.ChunkID(100 + len(client.objects))
	client.objects[id] = bytes.Clone(data)
	return omnistore.NativeChunkRef{PoolID: pool, ChunkID: id}, nil
}

func (client *compactOmniClient) ReadAt(_ context.Context, ref omnistore.NativeChunkRef, offset uint32, dst []byte) (int, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	data, ok := client.objects[ref.ChunkID]
	if ref.PoolID != 7 || !ok || uint64(offset)+uint64(len(dst)) > uint64(len(data)) {
		return 0, syscall.EIO
	}
	return copy(dst, data[offset:]), nil
}

func TestCompactPhysical(t *testing.T) {
	const blockSize = 4096
	conf := chunk.Config{BlockSize: blockSize, MaxUpload: 2, MaxDownload: 2, BufferSize: 64 << 20, CacheDir: "memory"}
	client := &compactOmniClient{objects: map[omnistore.ChunkID][]byte{
		50: bytes.Repeat([]byte("a"), blockSize),
		77: []byte("tail"),
	}}
	native, err := storage.New(client, 7)
	require.NoError(t, err)
	store, err := chunk.NewOmniChunkStore(native, "compact-test", conf, nil)
	require.NoError(t, err)
	slices := []meta.Slice{
		{Id: 1, Size: blockSize + 4, Off: blockSize - 2, Len: 6},
		{Len: 3},
		{Id: 1, Size: blockSize + 4, Off: blockSize + 1, Len: 3},
	}
	maps := map[uint64]meta.SliceStorage{1: {Blocks: []uint64{50, 77}}}
	blocks, err := CompactPhysical(conf, store, slices, 2, 0, maps)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	require.Equal(t, []byte("aatail\x00\x00\x00ail"), client.objects[omnistore.ChunkID(blocks[0])])

	blocks, err = CompactPhysical(conf, store, slices, 3, 0, nil)
	require.ErrorIs(t, err, syscall.EIO)
	require.Empty(t, blocks)

	pending := []meta.Slice{{Id: 5, Size: 10, Off: 3, Len: 4}}
	blocks, err = CompactPhysical(conf, store, pending, 5, 0, map[uint64]meta.SliceStorage{5: {Pending: []byte("0123456789")}})
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	require.Equal(t, []byte("3456"), client.objects[omnistore.ChunkID(blocks[0])])

	client.failPut = true
	blocks, err = CompactPhysical(conf, store, slices, 4, 0, maps)
	require.Error(t, err)
	require.Empty(t, blocks)
}
