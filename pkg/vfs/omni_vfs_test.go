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
	"os"
	"syscall"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"

	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type vfsPageLease struct {
	omnistore.PageReadLease
	data    []byte
	release func()
}

func (lease vfsPageLease) Close()                             {}
func (lease vfsPageLease) NativeBacked() bool                 { return true }
func (lease vfsPageLease) TakeBytes() ([]byte, func(), error) { return lease.data, lease.release, nil }

type vfsPageClient struct {
	omnistore.NativeClient
	lease vfsPageLease
}

func (client vfsPageClient) SharedReadLeaseSlots() int { return 2 }
func (client vfsPageClient) ReadPageLease(context.Context, omnistore.NativeChunkRef, uint32, uint32) (omnistore.PageReadLease, error) {
	return client.lease, nil
}

func TestOmniReadyPageRetirement(t *testing.T) {
	const size = 1 << 20
	for _, mode := range []string{"consumed", "idle with live reader", "invalidate", "truncate", "close"} {
		t.Run(mode, func(t *testing.T) {
			releases := 0
			payload := bytes.Repeat([]byte{0x5d}, size)
			native, err := storage.New(vfsPageClient{lease: vfsPageLease{data: payload, release: func() { releases++ }}}, 7)
			require.NoError(t, err)
			store, err := chunk.NewOmniChunkStore(native, uuid.NewString(), chunk.Config{BlockSize: size, MaxUpload: 1, MaxDownload: 1, BufferSize: 64 << 20, GetTimeout: time.Second}, prometheus.NewRegistry())
			require.NoError(t, err)
			borrower := store.NewPhysicalReader(size, []uint64{1}).(chunk.PageBorrower)
			page, err := borrower.BorrowPage(context.Background(), 0, size)
			require.NoError(t, err)
			require.True(t, page.HasExternalOwner())
			subpage := page.Slice(5, 7)
			t.Cleanup(func() {
				if subpage != nil {
					subpage.Release()
				}
			})
			file := &fileReader{inode: 7, refs: 1, length: size * 4, r: &dataReader{blockSize: size, bufferSize: 64 << 20, readAheadTotal: 64 << 20, maxRequests: 1}}
			file.r.files = map[Ino]*fileReader{file.inode: file}
			ready := &sliceReader{file: file, block: &frange{len: size}, state: READY, page: page, pageBytes: size, lastAccess: time.Now(), prev: &file.slices}
			file.slices, file.last = ready, &ready.next
			readBufferUsed.Add(size)
			t.Cleanup(func() {
				if file.slices == ready {
					ready.delete()
				}
			})
			switch mode {
			case "consumed":
				result := make([]byte, size)
				count, errno := file.Read(meta.Background(), 0, result[:size/2])
				require.Zero(t, errno)
				require.Equal(t, size/2, count)
				require.Same(t, ready, file.slices)
				count, errno = file.Read(meta.Background(), size/2, result[size/2:])
				require.Zero(t, errno)
				require.Equal(t, size/2, count)
				require.Equal(t, payload, result)
			case "idle with live reader":
				file.sessions[0] = session{total: size, readahead: size}
				ready.lastAccess = time.Now().Add(-2 * time.Second)
				ready.refs = 1
				file.releaseIdleBuffer()
				require.Same(t, ready, file.slices)
				require.Equal(t, sstate(INVALID), ready.state)
				require.Zero(t, releases)
				ready.refs = 0
				file.releaseIdleBuffer()
			case "invalidate":
				file.r.Invalidate(file.inode, size/2, size/2)
			case "truncate":
				file.r.Truncate(file.inode, size/2)
				require.EqualValues(t, size/2, file.length)
			case "close":
				file.Close(meta.Background())
				require.NotContains(t, file.r.files, file.inode)
			}
			require.Nil(t, file.slices)
			require.Zero(t, releases)
			require.Equal(t, payload[5:12], subpage.Data)
			subpage.Release()
			subpage = nil
			require.Equal(t, 1, releases)
		})
	}
}

func TestOmniStoreVFSIOAgainstCluster(t *testing.T) {
	endpoint := os.Getenv("OMNISTORE_JUICEFS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set OMNISTORE_JUICEFS_ENDPOINT to run against a live OmniStore cluster")
	}
	t.Setenv("OMNISTORE_JUICEFS_VFS_TEST", "1")

	v, blob := createTestVFS(nil, "")
	ctx := NewLogContext(meta.Background())
	fe, fh, eno := v.Create(ctx, 1, "omnistore-file", 0644, 0, syscall.O_RDWR)
	if eno != 0 {
		t.Fatalf("create file: %s", eno)
	}

	payload := make([]byte, 4<<20+32)
	for i := range payload {
		payload[i] = byte((i * 43) % 251)
	}
	if eno := v.Write(ctx, fe.Inode, payload, 0, fh); eno != 0 {
		t.Fatalf("write file: %s", eno)
	}
	if eno := v.Fsync(ctx, fe.Inode, 1, fh); eno != 0 {
		t.Fatalf("fsync file: %s", eno)
	}

	tail := make([]byte, 48)
	if n, eno := v.Read(ctx, fe.Inode, tail, 4<<20-16, fh); eno != 0 || n != len(tail) {
		t.Fatalf("range read across OmniStore chunks: n=%d err=%s", n, eno)
	}
	if !bytes.Equal(tail, payload[4<<20-16:4<<20-16+len(tail)]) {
		t.Fatal("VFS range read does not match data written to OmniStore")
	}

	var attr meta.Attr
	if eno := v.Truncate(ctx, fe.Inode, 1234, fh, &attr); eno != 0 {
		t.Fatalf("truncate file: %s", eno)
	}
	if eno := v.Fsync(ctx, fe.Inode, 1, fh); eno != 0 {
		t.Fatalf("fsync after truncate: %s", eno)
	}
	if attr.Length != 1234 {
		t.Fatalf("length after truncate: got %d, want 1234", attr.Length)
	}
	v.Release(ctx, fe.Inode, fh)
	if eno := v.Unlink(ctx, 1, "omnistore-file"); eno != 0 {
		t.Fatalf("unlink file: %s", eno)
	}
	object.Shutdown(blob)
}

func TestVFSPhysicalBlockPublication(t *testing.T) {
	const blockSize = 4096
	metaConf := meta.DefaultConf()
	metaConf.NoBGJob = true
	m := meta.NewClient("badger://"+t.TempDir(), metaConf)
	t.Cleanup(func() { _ = m.Shutdown() })
	format := meta.Format{Name: "test", UUID: uuid.NewString(), Storage: "mem", BlockSize: blockSize / 1024}
	require.NoError(t, m.Init(&format, false))
	_, err := m.Load(true)
	require.NoError(t, err)
	conf := &Config{
		Meta: metaConf, Format: format, FuseOpts: &FuseOptions{},
		Chunk: &chunk.Config{BlockSize: blockSize, MaxUpload: 2, MaxDownload: 2, BufferSize: 64 << 20, CacheDir: "memory", CacheSize: 1 << 20},
	}
	registry := prometheus.NewRegistry()
	client := &compactOmniClient{objects: make(map[omnistore.ChunkID][]byte)}
	native, err := storage.New(client, 7)
	require.NoError(t, err)
	store, err := chunk.NewOmniChunkStore(native, format.UUID, *conf.Chunk, registry)
	require.NoError(t, err)
	v := NewVFS(conf, m, store, registry, registry)
	ctx := NewLogContext(meta.Background())
	entry, handle, status := v.Create(ctx, 1, "native-file", 0644, 0, syscall.O_RDWR)
	require.Zero(t, status)
	defer v.Release(ctx, entry.Inode, handle)
	payload := append(bytes.Repeat([]byte("a"), blockSize), []byte("tail")...)
	require.Zero(t, v.Write(ctx, entry.Inode, payload, 0, handle))
	require.Zero(t, v.Fsync(ctx, entry.Inode, 1, handle))
	var logical []meta.Slice
	require.Zero(t, m.Read(meta.Background(), entry.Inode, 0, &logical))
	require.Len(t, logical, 1)
	maps, status := m.ReadPhysicalBlocks(meta.Background(), logical)
	require.Zero(t, status)
	blocks := maps[logical[0].Id]
	require.Len(t, blocks, 2)
	require.Equal(t, payload[:blockSize], client.objects[omnistore.ChunkID(blocks[0])])
	require.Equal(t, payload[blockSize:], client.objects[omnistore.ChunkID(blocks[1])])
	result := make([]byte, 6)
	n, status := v.Read(ctx, entry.Inode, result, blockSize-2, handle)
	require.Zero(t, status)
	require.Equal(t, len(result), n)
	require.Equal(t, []byte("aatail"), result)

	paths := []string{"/native-file [4096-4100]"}
	v.cacheFiller.Cache(ctx, EvictCache, paths, 2, nil)
	before := &CacheResponse{Locations: make(map[string]uint64)}
	v.cacheFiller.Cache(ctx, CheckCache, paths, 2, before)
	require.EqualValues(t, 4, before.MissBytes)
	v.cacheFiller.Cache(ctx, WarmupCache, paths, 2, nil)
	after := &CacheResponse{Locations: make(map[string]uint64)}
	v.cacheFiller.Cache(ctx, CheckCache, paths, 2, after)
	require.Zero(t, after.MissBytes)
	var cached uint64
	for _, bytes := range after.Locations {
		cached += bytes
	}
	require.EqualValues(t, 4, cached)

	client.mu.Lock()
	client.failPut = true
	client.mu.Unlock()
	failed, failedHandle, status := v.Create(ctx, 1, "failed-file", 0644, 0, syscall.O_RDWR)
	require.Zero(t, status)
	defer v.Release(ctx, failed.Inode, failedHandle)
	require.Zero(t, v.Write(ctx, failed.Inode, payload, 0, failedHandle))
	require.Equal(t, syscall.EIO, v.Fsync(ctx, failed.Inode, 1, failedHandle))
	logical = nil
	require.Zero(t, m.Read(meta.Background(), failed.Inode, 0, &logical))
	require.Empty(t, logical)
}
