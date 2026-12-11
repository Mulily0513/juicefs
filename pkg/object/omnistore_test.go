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

package object

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

type fakeOmniStore struct {
	mu        sync.Mutex
	data      map[string][]byte
	statCalls int
	deleted   map[string]bool
}

func newFakeOmniStore() *fakeOmniStore {
	return &fakeOmniStore{data: make(map[string][]byte), deleted: make(map[string]bool)}
}

func fakeKey(ref omnistore.ChunkRef) string {
	return strconv.FormatUint(ref.PoolID, 10) + ":" + ref.ChunkID
}

func (f *fakeOmniStore) ReadAt(_ context.Context, ref omnistore.ChunkRef, off uint32, p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.data[fakeKey(ref)]
	if !ok {
		return 0, omnistore.ErrNotFound
	}
	if int(off) >= len(data) {
		return 0, io.EOF
	}
	return copy(p, data[off:]), nil
}

func (f *fakeOmniStore) ReadChunk(_ context.Context, ref omnistore.ChunkRef, off, length uint32) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.data[fakeKey(ref)]
	if !ok {
		return nil, omnistore.ErrNotFound
	}
	if uint64(off) >= uint64(len(data)) {
		return nil, nil
	}
	end := uint64(off) + uint64(length)
	if end > uint64(len(data)) {
		end = uint64(len(data))
	}
	return append([]byte(nil), data[off:end]...), nil
}

func (f *fakeOmniStore) ReadChunkInto(ctx context.Context, ref omnistore.ChunkRef, off, length uint32, buffer []byte) ([]byte, error) {
	data, err := f.ReadChunk(ctx, ref, off, length)
	return append(buffer[:0], data...), err
}

func (f *fakeOmniStore) PutChunk(_ context.Context, ref omnistore.ChunkRef, p []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fakeKey(ref)
	if f.deleted[key] {
		return omnistore.ErrDeleted
	}
	if data, ok := f.data[key]; ok {
		if bytes.Equal(data, p) {
			return nil
		}
		return omnistore.ErrConflict
	}
	if len(p) > int(omnistore.MaxChunkSize) {
		return omnistore.ErrOutOfRange
	}
	f.data[key] = append([]byte(nil), p...)
	return nil
}

// A regression tripwire: production adapter must never invoke Mutable writes.
func (f *fakeOmniStore) WriteAt(context.Context, omnistore.ChunkRef, uint32, []byte) (int, error) {
	panic("JuiceFS adapter invoked Mutable WriteAt")
}

func (f *fakeOmniStore) Stat(_ context.Context, ref omnistore.ChunkRef) (omnistore.ChunkInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statCalls++
	data, ok := f.data[fakeKey(ref)]
	if !ok {
		return omnistore.ChunkInfo{}, omnistore.ErrNotFound
	}
	return omnistore.ChunkInfo{Size: uint32(len(data))}, nil
}

func (f *fakeOmniStore) Delete(_ context.Context, ref omnistore.ChunkRef) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fakeKey(ref)
	f.deleted[key] = true
	delete(f.data, key)
	return nil
}

func (f *fakeOmniStore) ListChunks(_ context.Context, poolID uint64, prefix, marker string, limit uint32) ([]omnistore.ChunkEntry, bool, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	poolPrefix := strconv.FormatUint(poolID, 10) + ":"
	keys := make([]string, 0)
	for key := range f.data {
		if !strings.HasPrefix(key, poolPrefix) {
			continue
		}
		objectID := strings.TrimPrefix(key, poolPrefix)
		if !strings.HasPrefix(objectID, prefix) || (marker != "" && objectID <= marker) {
			continue
		}
		keys = append(keys, objectID)
	}
	sort.Strings(keys)
	if limit == 0 {
		return nil, false, "", nil
	}
	hasMore := uint64(len(keys)) > uint64(limit)
	if hasMore {
		keys = keys[:limit]
	}
	entries := make([]omnistore.ChunkEntry, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, omnistore.ChunkEntry{ChunkID: key, Size: uint32(len(f.data[poolPrefix+key]))})
	}
	next := ""
	if hasMore && len(entries) > 0 {
		next = entries[len(entries)-1].ChunkID
	}
	return entries, hasMore, next, nil
}

func (f *fakeOmniStore) Close() error { return nil }

func TestOmniStoreReadBufferLifetime(t *testing.T) {
	store := &omnistoreStorage{client: newFakeOmniStore(), poolID: 1}
	ctx := context.Background()
	a := bytes.Repeat([]byte("a"), 128<<10)
	b := bytes.Repeat([]byte("b"), 128<<10)
	for key, data := range map[string][]byte{"a": a, "b": b} {
		if err := store.Put(ctx, key, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	first, err := store.Get(ctx, "a", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := store.Get(ctx, "b", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(first)
	if err != nil || !bytes.Equal(data, a) {
		t.Fatalf("another Get overwrote an open reader: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	// The first lease can be reused while the second reader remains untouched.
	for i := 0; i < 10; i++ {
		reader, err := store.Get(ctx, "a", 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
	}
	data, err = io.ReadAll(second)
	if err != nil || !bytes.Equal(data, b) {
		t.Fatalf("Close/reuse corrupted another lease: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := second.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("closed reader retained pooled bytes: %d %v", n, err)
	}
	if _, err := store.Get(ctx, "absent", 0, -1); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing object: %v", err)
	}
}

func TestOmniStoreIdleBuffersAreBounded(t *testing.T) {
	var pool omniBufferPool
	leases := make([]*[]byte, 64)
	for i := range leases {
		leases[i] = pool.Get()
		*leases[i] = make([]byte, 128<<10)
	}
	for _, lease := range leases {
		pool.Put(lease)
	}
	if got := len(pool.idle); got != 4 {
		t.Fatalf("idle leases = %d, want bounded retention of 4", got)
	}
	for i := 0; i < 4; i++ {
		if len(*pool.Get()) != 128<<10 {
			t.Fatal("retained lease was not reused")
		}
	}
	if len(*pool.Get()) != 0 {
		t.Fatal("overflow leases were retained")
	}
}

func TestOmniStorePhysicalPayloadSize(t *testing.T) {
	store := &omnistoreStorage{client: newFakeOmniStore(), poolID: 1}
	ctx := context.Background()
	// The logical key size is not a physical limit: compression/encryption can
	// add overhead. An unbounded read must still retrieve all physical bytes.
	key := "chunks/1_0_131072"
	payload := bytes.Repeat([]byte{0x39}, (128<<10)+97)
	if err := store.Put(ctx, key, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	r, err := store.Get(ctx, key, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.(*omniReadCloser).Size() >= int64(omnistore.MaxChunkSize) {
		t.Fatal("small block unnecessarily allocated 4 MiB")
	}
	data, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("physical overhead was truncated: %d %v", len(data), err)
	}
}

func TestParseOmniStoreEndpoint(t *testing.T) {
	parsed, err := parseOmniStoreEndpoint("omnistore://pool/sync-prefix?pool-id=7&mon=mon-a:3333,mon-b:3333&mon=mon-c:3333")
	if err != nil {
		t.Fatal(err)
	}
	if parsed.poolID != 7 {
		t.Fatalf("pool id: got %d, want 7", parsed.poolID)
	}
	if got, want := len(parsed.monitors), 3; got != want {
		t.Fatalf("monitor count: got %d, want %d", got, want)
	}
	if parsed.prefix != "sync-prefix/" {
		t.Fatalf("prefix: got %q, want %q", parsed.prefix, "sync-prefix/")
	}

	if _, err := parseOmniStoreEndpoint("omnistore://pool?mon=mon-a:3333"); err == nil {
		t.Fatal("expected missing pool-id error")
	}
	if _, err := parseOmniStoreEndpoint("omnistore://pool?pool-id=7"); err == nil {
		t.Fatal("expected missing monitor error")
	}
}

func TestOmniStorePrefixScopesKeys(t *testing.T) {
	client := newFakeOmniStore()
	first := &omnistoreStorage{client: client, poolID: 1, prefix: "first/"}
	second := &omnistoreStorage{client: client, poolID: 1, prefix: "second/"}
	ctx := context.Background()

	if err := first.Put(ctx, "same", bytes.NewReader([]byte("first"))); err != nil {
		t.Fatal(err)
	}
	if err := second.Put(ctx, "same", bytes.NewReader([]byte("second"))); err != nil {
		t.Fatal(err)
	}
	if _, ok := client.data[fakeKey(omnistore.ChunkRef{PoolID: 1, ChunkID: "first/same"})]; !ok {
		t.Fatal("first prefix was not applied to the physical key")
	}
	if got := string(readOmniObject(t, first, "same", 0, -1)); got != "first" {
		t.Fatalf("first prefix read: got %q", got)
	}
	if got := string(readOmniObject(t, second, "same", 0, -1)); got != "second" {
		t.Fatalf("second prefix read: got %q", got)
	}

	objects, more, next, err := first.List(ctx, "", "", "", "", 10, false)
	if err != nil {
		t.Fatal(err)
	}
	if more || next != "" || len(objects) != 1 || objects[0].Key() != "same" {
		t.Fatalf("scoped list: objects=%v more=%v next=%q", objects, more, next)
	}
}

func TestOmniStoreObjectOperations(t *testing.T) {
	store := &omnistoreStorage{
		client: newFakeOmniStore(),
		poolID: 1,
	}
	ctx := context.Background()

	if err := store.Put(ctx, "object-1", bytes.NewReader([]byte("hello"))); err != nil {
		t.Fatal(err)
	}
	r, err := store.Get(ctx, "object-1", 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(data), "ell"; got != want {
		t.Fatalf("range read: got %q, want %q", got, want)
	}

	info, err := store.Head(ctx, "object-1")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := info.Size(), int64(5); got != want {
		t.Fatalf("head size: got %d, want %d", got, want)
	}

	if err := store.Delete(ctx, "object-1"); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, "object-1"); err != nil {
		t.Fatalf("delete should be idempotent: %v", err)
	}
	if _, err := store.Head(ctx, "object-1"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("head after delete: got %v, want os.ErrNotExist", err)
	}
}

func TestOmniStoreJuiceFSChunkReadUsesEncodedSize(t *testing.T) {
	client := newFakeOmniStore()
	store := &omnistoreStorage{client: client, poolID: 1}
	ctx := context.Background()
	key := "chunks/0/0/42_0_5"
	if err := store.Put(ctx, key, bytes.NewReader([]byte("hello"))); err != nil {
		t.Fatal(err)
	}

	client.mu.Lock()
	client.statCalls = 0
	client.mu.Unlock()
	got := readOmniObject(t, store, key, 1, 3)
	if string(got) != "ell" {
		t.Fatalf("chunk range read: got %q, want %q", got, "ell")
	}
	client.mu.Lock()
	statCalls := client.statCalls
	client.mu.Unlock()
	if statCalls != 0 {
		t.Fatalf("chunk fast path issued %d Stat calls, want 0", statCalls)
	}

	if got := readOmniObject(t, store, key, 0, -1); string(got) != "hello" {
		t.Fatalf("full chunk read: got %q, want %q", got, "hello")
	}
}

func TestOmniStoreJuiceFSChunkFullReadUsesPhysicalSize(t *testing.T) {
	client := newFakeOmniStore()
	store := &omnistoreStorage{client: client, poolID: 1}
	key := "chunks/0/0/43_0_1048576"
	physical := []byte("compressed")

	client.mu.Lock()
	client.data[fakeKey(omnistore.ChunkRef{PoolID: 1, ChunkID: key})] = append([]byte(nil), physical...)
	client.statCalls = 0
	client.mu.Unlock()

	got := readOmniObject(t, store, key, 0, -1)
	if !bytes.Equal(got, physical) {
		t.Fatalf("full compressed chunk read: got %q, want %q", got, physical)
	}
	client.mu.Lock()
	statCalls := client.statCalls
	client.mu.Unlock()
	if statCalls != 0 {
		t.Fatalf("full compressed chunk read issued %d Stat calls, want 0", statCalls)
	}
}

func readOmniObject(t *testing.T, store ObjectStorage, key string, off, limit int64) []byte {
	t.Helper()
	r, err := store.Get(context.Background(), key, off, limit)
	if err != nil {
		t.Fatalf("get %q: %v", key, err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read %q: %v", key, err)
	}
	return data
}

// TestOmniStoreAgainstCluster exercises the ObjectStorage operations currently
// backed by the OmniStore Chunk API. It deliberately does not call
// testStorage: Copy and multipart operations are still unsupported.

func TestOmniStoreImmutableContract(t *testing.T) {
	store := &omnistoreStorage{client: newFakeOmniStore(), poolID: 1}
	testOmniImmutableContract(t, store)

}

func testOmniImmutableContract(t *testing.T, store ObjectStorage) {
	t.Helper()
	ctx := context.Background()
	prefix := fmt.Sprintf("immutable-%d/", time.Now().UnixNano())
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"small", []byte("hello")},
		{"empty", nil},
		{"maximum", bytes.Repeat([]byte{0x73}, int(omnistore.MaxChunkSize))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := prefix + tc.name
			defer func() {
				if err := store.Delete(ctx, key); err != nil {
					t.Error(err)
				}
			}()
			if err := store.Put(ctx, key, bytes.NewReader(tc.data)); err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, key, bytes.NewReader(tc.data)); err != nil {
				t.Fatalf("idempotent Put: %v", err)
			}
			if got := readOmniObject(t, store, key, 0, -1); !bytes.Equal(got, tc.data) {
				t.Fatal("payload mismatch")
			}
			info, err := store.Head(ctx, key)
			if err != nil || info.Size() != int64(len(tc.data)) {
				t.Fatalf("Head: %v %v", info, err)
			}
			if err := store.Put(ctx, key, bytes.NewReader([]byte("different"))); !errors.Is(err, omnistore.ErrConflict) {
				t.Fatalf("overwrite: %v", err)
			}
			if err := store.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, key, bytes.NewReader(tc.data)); !errors.Is(err, omnistore.ErrDeleted) {
				t.Fatalf("deleted ID reused: %v", err)
			}
			if _, err := store.Get(ctx, key, 0, 0); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("zero-range missing Get: %v", err)
			}
		})
	}
	key := prefix + "oversize"
	if err := store.Put(ctx, key, bytes.NewReader(make([]byte, int(omnistore.MaxChunkSize)+1))); !errors.Is(err, omnistore.ErrOutOfRange) {
		t.Fatalf("oversize: %v", err)
	}
	if _, err := store.Head(ctx, key); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversize created an object: %v", err)
	}
	if store.Limits().IsSupportMultipartUpload {
		t.Fatal("immutable adapter advertises multipart")
	}
	if _, err := store.CreateMultipartUpload(ctx, prefix+"multipart"); err == nil {
		t.Fatal("multipart unexpectedly supported")
	}
}

func TestOmniStoreImmutableList(t *testing.T) {
	client := newFakeOmniStore()
	store := &omnistoreStorage{client: client, poolID: 1, prefix: "volume/"}
	ctx := context.Background()
	for _, key := range []string{"chunks/a", "chunks/b", "chunks/c"} {
		if err := store.Put(ctx, key, strings.NewReader(key)); err != nil {
			t.Fatal(err)
		}
	}
	first, more, next, err := store.List(ctx, "chunks/", "", "", "", 2, false)
	if err != nil || !more || next != "chunks/b" || len(first) != 2 {
		t.Fatalf("first page: %v %v %q %v", first, more, next, err)
	}
	second, more, next, err := store.List(ctx, "chunks/", "", next, "", 2, false)
	if err != nil || more || next != "" || len(second) != 1 || second[0].Key() != "chunks/c" {
		t.Fatalf("second page: %v %v %q %v", second, more, next, err)
	}
	if len(client.data) != 3 {
		t.Fatal("adapter created auxiliary metadata chunks")
	}
	if _, _, _, err := store.List(ctx, "", "", "", "/", 2, false); err == nil {
		t.Fatal("delimiter support unexpectedly advertised")
	}
}

func TestOmniStoreImmutableReadErrors(t *testing.T) {
	client := newFakeOmniStore()
	store := &omnistoreStorage{client: client, poolID: 1}
	ctx := context.Background()
	for _, tc := range []struct{ off, limit int64 }{{-1, -1}, {0, -2}} {
		if _, err := store.Get(ctx, "chunks/1_0_5", tc.off, tc.limit); !errors.Is(err, omnistore.ErrInvalidArgument) {
			t.Fatal(err)
		}
	}
	if _, err := store.Get(ctx, "chunks/1_0_5", 0, -1); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := store.Put(ctx, "chunks/2_0_5", strings.NewReader("bad")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, "chunks/2_0_5", 0, 5); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short exact read: %v", err)
	}
	// Compression can enlarge a small block. Full reads return physical bytes,
	// not the logical size encoded in the key.
	if err := store.Put(ctx, "chunks/3_0_1", strings.NewReader("compressed-header")); err != nil {
		t.Fatal(err)
	}
	if got := readOmniObject(t, store, "chunks/3_0_1", 0, -1); string(got) != "compressed-header" {
		t.Fatal(string(got))
	}
}

func TestOmniStoreSizedReaderRemainingBytes(t *testing.T) {
	client := newFakeOmniStore()
	store := &omnistoreStorage{client: client, poolID: 1}
	ctx := context.Background()
	reader := bytes.NewReader([]byte("prefix-payload"))
	if _, err := reader.Seek(7, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, "chunks/4_0_7", reader); err != nil {
		t.Fatal(err)
	}
	if got := readOmniObject(t, store, "chunks/4_0_7", 0, -1); string(got) != "payload" {
		t.Fatalf("remaining bytes = %q", got)
	}
	if err := store.Put(ctx, "too-large", bytes.NewReader(make([]byte, int(omnistore.MaxChunkSize)+1))); !errors.Is(err, omnistore.ErrOutOfRange) {
		t.Fatalf("oversized sized reader = %v", err)
	}
	if _, err := store.read(ctx, "overflow", 0, 4294967296, true); !errors.Is(err, omnistore.ErrOutOfRange) {
		t.Fatalf("overflowing read length = %v", err)
	}
}

type blockedOmniPutStore struct {
	*fakeOmniStore
	entered chan []byte
	resume  chan error
}

func (f *blockedOmniPutStore) PutChunk(ctx context.Context, ref omnistore.ChunkRef, data []byte) error {
	if ref.ChunkID == "held" {
		f.entered <- data
		select {
		case err := <-f.resume:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return f.fakeOmniStore.PutChunk(ctx, ref, data)
}

func TestOmniStorePutBufferLifetime(t *testing.T) {
	for _, outcome := range []string{"success", "error", "cancel"} {
		t.Run(outcome, func(t *testing.T) {
			client := &blockedOmniPutStore{
				fakeOmniStore: newFakeOmniStore(),
				entered:       make(chan []byte, 1), resume: make(chan error, 1),
			}
			defer close(client.resume)
			store := &omnistoreStorage{client: client, poolID: 1}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			large := bytes.Repeat([]byte{0xa7}, int(omnistore.MaxChunkSize))
			finished := make(chan error, 1)
			go func() { finished <- store.Put(ctx, "held", bytes.NewReader(large)) }()
			var held []byte
			select {
			case held = <-client.entered:
			case <-ctx.Done():
				t.Fatal("Put never reached the synchronous SDK call")
			}
			// Concurrent calls must not reuse the in-flight payload's lease.
			for i, data := range [][]byte{[]byte("short"), nil, bytes.Repeat([]byte{0x39}, len(large))} {
				key := fmt.Sprintf("other-%d", i)
				if err := store.Put(ctx, key, bytes.NewReader(data)); err != nil {
					t.Fatal(err)
				}
				if got := readOmniObject(t, store, key, 0, -1); !bytes.Equal(got, data) {
					t.Fatal("buffer reuse exposed stale bytes or incorrect length")
				}
			}
			if !bytes.Equal(held, large) {
				t.Fatal("in-flight SDK payload was overwritten by another Put")
			}
			var want error
			switch outcome {
			case "error":
				want = omnistore.ErrUnavailable
				client.resume <- want
			case "cancel":
				want = context.Canceled
				cancel()
			default:
				client.resume <- nil
			}
			select {
			case err := <-finished:
				if !errors.Is(err, want) {
					t.Fatalf("Put returned %v, want %v", err, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Put did not release its lease")
			}
			if err := store.Put(context.Background(), "after", bytes.NewReader([]byte("after"))); err != nil {
				t.Fatal(err)
			}
			if outcome == "success" && !bytes.Equal(readOmniObject(t, store, "held", 0, -1), large) {
				t.Fatal("successful Put data changed after the scratch buffer was returned")
			}
		})
	}
}

func TestOmniStoreRejectsUnknownDataTransport(t *testing.T) {
	t.Setenv("OMNISTORE_SDK_DATA_TRANSPORT", "unknown")
	storage, err := CreateStorage("omnistore", "omnistore:///?mon=127.0.0.1&pool-id=2", "", "", "")
	if storage != nil || !errors.Is(err, omnistore.ErrInvalidArgument) {
		t.Fatalf("unexpected storage=%v error=%v", storage, err)
	}
}

func TestOmniStoreAgainstCluster(t *testing.T) {
	endpoint := os.Getenv("OMNISTORE_JUICEFS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set OMNISTORE_JUICEFS_ENDPOINT for the live Immutable cluster")
	}
	storage, err := CreateStorage("omnistore", endpoint, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer Shutdown(storage)
	store := storage.(*omnistoreStorage)
	client := store.client.(omnistore.Client)
	ref := store.ref(fmt.Sprintf("mutable-must-fail-%d", time.Now().UnixNano()))
	if _, err := client.WriteAt(context.Background(), ref, 0, []byte("forbidden")); !errors.Is(err, omnistore.ErrUnsupported) {
		t.Fatalf("cluster is not an Immutable pool: WriteAt returned %v", err)
	}
	testOmniImmutableContract(t, store)
	t.Run("parallel-read-without-retry", func(t *testing.T) {
		parsed, err := parseOmniStoreEndpoint(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := omnistore.New(omnistore.Config{
			Monitors: parsed.monitors, PoolID: parsed.poolID,
			DataTransport:  os.Getenv("OMNISTORE_SDK_DATA_TRANSPORT"),
			RequestTimeout: 10 * time.Second, MaxRetries: 0,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		ctx := context.Background()
		key := fmt.Sprintf("parallel-read-%d", time.Now().UnixNano())
		payload := bytes.Repeat([]byte{0x57}, int(omnistore.MaxChunkSize))
		if err := store.Put(ctx, key, bytes.NewReader(payload)); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := store.Delete(ctx, key); err != nil {
				t.Error(err)
			}
		}()
		start := make(chan struct{})
		results := make(chan error, 16)
		for i := 0; i < 16; i++ {
			go func() {
				<-start
				buf := make([]byte, len(payload))
				for j := 0; j < 3; j++ {
					n, err := reader.ReadAt(ctx, store.ref(key), 0, buf)
					if err != nil {
						results <- err
						return
					}
					if n != len(buf) || !bytes.Equal(buf, payload) {
						results <- fmt.Errorf("concurrent payload mismatch")
						return
					}
				}
				results <- nil
			}()
		}
		close(start)
		for i := 0; i < 16; i++ {
			if err := <-results; err != nil {
				t.Error(err)
			}
		}
	})
}

func TestOmniStoreCancelledRequestsAgainstCluster(t *testing.T) {
	endpoint := os.Getenv("OMNISTORE_JUICEFS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set OMNISTORE_JUICEFS_ENDPOINT to run against a live OmniStore cluster")
	}
	store, err := CreateStorage("omnistore", endpoint, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer Shutdown(store)

	key := fmt.Sprintf("juicefs-live-cancel-%d/object", time.Now().UnixNano())
	operations := []struct {
		name string
		call func(context.Context) error
	}{
		{name: "put", call: func(ctx context.Context) error {
			return store.Put(ctx, key, bytes.NewReader([]byte("cancelled")))
		}},
		{name: "get", call: func(ctx context.Context) error {
			reader, err := store.Get(ctx, key, 0, -1)
			if reader != nil {
				_ = reader.Close()
			}
			return err
		}},
		{name: "head", call: func(ctx context.Context) error {
			_, err := store.Head(ctx, key)
			return err
		}},
		{name: "list", call: func(ctx context.Context) error {
			_, _, _, err := store.List(ctx, "juicefs-live-cancel-", "", "", "", 10, false)
			return err
		}},
		{name: "delete", call: func(ctx context.Context) error {
			return store.Delete(ctx, key)
		}},
	}
	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			started := time.Now()
			err := operation.call(ctx)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want context.Canceled", err)
			}
			if elapsed := time.Since(started); elapsed > time.Second {
				t.Fatalf("cancelled request took %s", elapsed)
			}
		})
	}
}

func readOmniObjectForTest(ctx context.Context, store ObjectStorage, key string) ([]byte, error) {
	r, err := store.Get(ctx, key, 0, -1)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	return data, nil
}
