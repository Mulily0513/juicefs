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

package fs

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/vfs"
)

// TestOmniStoreFileSystemAgainstCluster exercises the filesystem data path
// with the real OmniStore object backend. The metadata tree remains in-memory
// so this test isolates JuiceFS file operations from metadata engines.
func TestOmniStoreFileSystemAgainstCluster(t *testing.T) {
	endpoint := os.Getenv("OMNISTORE_JUICEFS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set OMNISTORE_JUICEFS_ENDPOINT to run against a live OmniStore cluster")
	}

	m := meta.NewClient("memkv://", nil)
	format := &meta.Format{
		Name:        "omnistore-fs-test",
		BlockSize:   4096,
		Capacity:    1 << 30,
		Compression: "none",
		DirStats:    true,
	}
	if err := m.Init(format, true); err != nil {
		t.Fatalf("init metadata: %s", err)
	}

	conf := vfs.Config{
		Meta: meta.DefaultConf(),
		Chunk: &chunk.Config{
			BlockSize:   format.BlockSize << 10,
			Compress:    "none",
			CacheDir:    "memory",
			CacheSize:   16 << 20,
			MaxUpload:   2,
			MaxDownload: 200,
			BufferSize:  16 << 20,
			PutTimeout:  10 * time.Second,
			GetTimeout:  10 * time.Second,
		},
		DirEntryTimeout: time.Millisecond * 100,
		EntryTimeout:    time.Millisecond * 100,
		AttrTimeout:     time.Millisecond * 100,
	}
	rawObjStore, err := object.CreateStorage("omnistore", endpoint, "", "", "")
	if err != nil {
		t.Fatalf("create OmniStore backend: %s", err)
	}
	objStore := object.WithPrefix(rawObjStore, fmt.Sprintf("juicefs-live-fs-%d/", time.Now().UnixNano()))
	store := chunk.NewCachedStore(objStore, *conf.Chunk, nil)
	jfs, err := NewFileSystem(&conf, m, store, nil)
	if err != nil {
		object.Shutdown(rawObjStore)
		t.Fatalf("initialize filesystem: %s", err)
	}
	defer func() {
		_ = jfs.Close()
		object.Shutdown(rawObjStore)
	}()

	ctx := meta.NewContext(1, 1, []uint32{2})
	f, eno := jfs.Create(ctx, "/omnistore-e2e", 0666, 022)
	if eno != 0 {
		t.Fatalf("create file: %s", eno)
	}

	const tailOffset = 4<<20 - 16
	payload := make([]byte, 4<<20+32)
	for i := range payload {
		payload[i] = byte((i * 31) % 251)
	}
	if n, eno := f.Pwrite(ctx, payload, 0); eno != 0 || n != len(payload) {
		t.Fatalf("write across OmniStore chunks: n=%d err=%s", n, eno)
	}
	if eno := f.Fsync(ctx); eno != 0 {
		t.Fatalf("fsync: %s", eno)
	}
	if info, err := f.Stat(); err != nil || info.Size() != int64(len(payload)) {
		t.Fatalf("stat after write: size=%d err=%v", info.Size(), err)
	}
	// Read the actual backend, not the file cache, to capture immutable IDs.
	before, more, _, err := objStore.List(ctx, "chunks/", "", "", "", 100, false)
	if err != nil || more || len(before) < 2 {
		t.Fatalf("persisted file chunks: count=%d more=%v err=%v", len(before), more, err)
	}
	oldBlocks := make(map[string][]byte)
	for _, block := range before {
		r, err := objStore.Get(ctx, block.Key(), 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatal(err)
		}
		oldBlocks[block.Key()] = data
	}

	tail := make([]byte, 48)
	if n, err := f.Pread(ctx, tail, tailOffset); err != nil || n != len(tail) {
		t.Fatalf("range read across chunk boundary: n=%d err=%v", n, err)
	}
	if !bytes.Equal(tail, payload[tailOffset:tailOffset+int64(len(tail))]) {
		t.Fatal("range read does not match data written to OmniStore")
	}
	// Overwriting a file offset must create a new slice, never overwrite an ID.
	replacement := bytes.Repeat([]byte("COW"), 100)
	if n, eno := f.Pwrite(ctx, replacement, 17); eno != 0 || n != len(replacement) {
		t.Fatalf("file overwrite: n=%d err=%s", n, eno)
	}
	if eno := f.Fsync(ctx); eno != 0 {
		t.Fatalf("fsync overwrite: %s", eno)
	}
	copy(payload[17:], replacement)
	after, more, _, err := objStore.List(ctx, "chunks/", "", "", "", 100, false)
	if err != nil || more {
		t.Fatalf("list after COW: %v", err)
	}
	newIDs := 0
	for _, block := range after {
		if _, existed := oldBlocks[block.Key()]; !existed {
			newIDs++
		}
	}
	if newIDs == 0 {
		t.Fatal("file overwrite did not create a new immutable block")
	}
	for key, want := range oldBlocks {
		r, err := objStore.Get(ctx, key, 0, -1)
		if err != nil {
			t.Fatalf("old block %s: %v", key, err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("COW modified old block %s: %v", key, err)
		}
	}
	got := make([]byte, len(payload))
	if n, err := f.Pread(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
		t.Fatalf("file read after COW overwrite: n=%d err=%v", n, err)
	}

	if eno := f.Truncate(ctx, 1234); eno != 0 {
		t.Fatalf("truncate: %s", eno)
	}
	if eno := f.Fsync(ctx); eno != 0 {
		t.Fatalf("fsync after truncate: %s", eno)
	}
	if info, err := f.Stat(); err != nil || info.Size() != 1234 {
		t.Fatalf("stat after truncate: size=%d err=%v", info.Size(), err)
	}
	if eno := f.Close(ctx); eno != 0 {
		t.Fatalf("close: %s", eno)
	}
	if eno := jfs.Unlink(ctx, "/omnistore-e2e"); eno != 0 {
		t.Fatalf("unlink: %s", eno)
	}
}
