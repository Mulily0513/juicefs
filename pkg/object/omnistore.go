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
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	omnistore "omnistorage/sdk/go"
)

// Only create-only operations are available here. File overwrites/truncation
// belong to JuiceFS metadata's COW path, not to the storage adapter.
type omniChunkClient interface {
	omnistore.ImmutableChunkStore
	Close() error
}

type omnistoreStorage struct {
	DefaultObjectStorage
	client     omniChunkClient
	poolID     uint64
	prefix     string
	endpoint   string
	metrics    *omniSDKMetrics
	putBuffers omniBufferPool
}

var _ ObjectStorage = (*omnistoreStorage)(nil)

// Limit idle leases independently of GC frequency and scheduler P count.
// Active readers keep their own buffers; a full pool never blocks Close.
type omniBufferPool struct {
	once sync.Once
	idle chan *[]byte
}

func (p *omniBufferPool) Get() *[]byte {
	p.once.Do(func() { p.idle = make(chan *[]byte, 4) })
	select {
	case b := <-p.idle:
		return b
	default:
		return new([]byte)
	}
}

func (p *omniBufferPool) Put(b *[]byte) {
	select {
	case p.idle <- b:
	default:
	}
}

func (s *omnistoreStorage) String() string                   { return s.endpoint }
func (s *omnistoreStorage) Create(ctx context.Context) error { return ctx.Err() }
func (s *omnistoreStorage) ref(key string) omnistore.ChunkRef {
	return omnistore.ChunkRef{PoolID: s.poolID, ChunkID: s.prefix + key}
}

func (s *omnistoreStorage) Put(ctx context.Context, key string, in io.Reader, getters ...AttrGetter) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var data []byte
	var err error
	if reader, ok := in.(*bytes.Reader); ok {
		// JuiceFS supplies bytes.Reader for complete blocks. Avoid ReadAll's
		// repeated growth/copies, without accessing the reader's private fields.
		if reader.Len() > int(omnistore.MaxChunkSize) {
			return fmt.Errorf("omnistore put %q: %w", key, omnistore.ErrOutOfRange)
		}
		// The SDK consumes the payload synchronously, including its retries.
		// Keep this lease until PutChunk returns, even on cancellation/error.
		scratch := s.putBuffers.Get()
		if cap(*scratch) < reader.Len() {
			*scratch = make([]byte, reader.Len())
		}
		data = (*scratch)[:reader.Len()]
		defer s.putBuffers.Put(scratch)
		_, err = io.ReadFull(reader, data)
	} else {
		data, err = io.ReadAll(io.LimitReader(in, int64(omnistore.MaxChunkSize)+1))
	}
	if err != nil {
		return err
	}
	if len(data) > int(omnistore.MaxChunkSize) {
		return fmt.Errorf("omnistore put %q: maximum physical block is %d bytes: %w", key, omnistore.MaxChunkSize, omnistore.ErrOutOfRange)
	}
	if err = s.client.PutChunk(ctx, s.ref(key), data); err != nil {
		return mapOmniError(err)
	}
	attrs := ApplyGetters(getters...)
	if attrs.requestSize != nil {
		*attrs.requestSize = int64(len(data))
	}
	return nil
}

func (s *omnistoreStorage) Get(ctx context.Context, key string, off, limit int64, getters ...AttrGetter) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if off < 0 || limit < -1 {
		return nil, omnistore.ErrInvalidArgument
	}
	size, encoded := juiceFSChunkSize(key)
	// Unbounded reads must allow compression overhead as well as compressed
	// short reads. A key encodes the logical size, not the physical payload size.
	if encoded && limit < 0 && off < int64(omnistore.MaxChunkSize) {
		return s.read(ctx, key, off, int64(omnistore.MaxChunkSize)-off, false, getters...)
	}
	if !encoded || off >= size || limit == 0 {
		info, err := s.client.Stat(ctx, s.ref(key))
		if err != nil {
			return nil, mapOmniError(err)
		}
		size = int64(info.Size)
	}
	length := size - off
	if length < 0 {
		length = 0
	}
	if limit >= 0 && limit < length {
		length = limit
	}
	return s.read(ctx, key, off, length, true, getters...)
}

func (s *omnistoreStorage) read(ctx context.Context, key string, off, length int64, exact bool, getters ...AttrGetter) (io.ReadCloser, error) {
	var data []byte
	if length > 0 {
		if uint64(off)+uint64(length) > uint64(omnistore.MaxChunkSize) {
			return nil, omnistore.ErrOutOfRange
		}
		var err error
		data, err = s.client.ReadChunk(ctx, s.ref(key), uint32(off), uint32(length))
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, mapOmniError(err)
		}
		if int64(len(data)) > length || (exact && int64(len(data)) != length) {
			return nil, fmt.Errorf("omnistore get %q: %w", key, io.ErrUnexpectedEOF)
		}
	}
	attrs := ApplyGetters(getters...)
	if attrs.requestSize != nil {
		*attrs.requestSize = int64(len(data))
	}
	return &omniReadCloser{Reader: *bytes.NewReader(data)}, nil
}

// Each response owns its bytes; Close releases even partially consumed data.
type omniReadCloser struct {
	bytes.Reader
}

func (r *omniReadCloser) Close() error {
	r.Reader.Reset(nil)
	return nil
}

func (s *omnistoreStorage) Delete(ctx context.Context, key string, _ ...AttrGetter) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.client.Delete(ctx, s.ref(key))
	if errors.Is(err, omnistore.ErrNotFound) {
		return nil
	}
	return mapOmniError(err)
}

// ChunkInfo has no durable creation time yet. Report observation time so GC
// conservatively retains unreferenced blocks instead of guessing their age.
// File mtime is owned by JuiceFS metadata; age-based orphan GC is not supported.
func omniChunkObject(key string, size uint32) Object {
	return &obj{key: key, size: int64(size), mtime: time.Now(), isDir: strings.HasSuffix(key, "/")}
}

func (s *omnistoreStorage) Head(ctx context.Context, key string) (Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := s.client.Stat(ctx, s.ref(key))
	if err != nil {
		return nil, mapOmniError(err)
	}
	return omniChunkObject(key, info.Size), nil
}

func (s *omnistoreStorage) List(ctx context.Context, prefix, startAfter, token, delimiter string, limit int64, _ bool) ([]Object, bool, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, "", err
	}
	if delimiter != "" {
		return nil, false, "", notSupported
	}
	if limit <= 0 {
		return nil, false, "", nil
	}
	if limit > int64(^uint32(0)) {
		limit = int64(^uint32(0))
	}
	marker := startAfter
	if token != "" {
		marker = token
	}
	physicalMarker := ""
	if marker != "" {
		physicalMarker = s.prefix + marker
	}
	entries, more, next, err := s.client.ListChunks(ctx, s.poolID, s.prefix+prefix, physicalMarker, uint32(limit))
	if err != nil {
		return nil, false, "", mapOmniError(err)
	}
	objects := make([]Object, 0, len(entries))
	for _, entry := range entries {
		if !strings.HasPrefix(entry.ChunkID, s.prefix+prefix) {
			return nil, false, "", fmt.Errorf("omnistore list returned a key outside the namespace")
		}
		objects = append(objects, omniChunkObject(strings.TrimPrefix(entry.ChunkID, s.prefix), entry.Size))
	}
	if more {
		if next == "" || next <= physicalMarker || !strings.HasPrefix(next, s.prefix) {
			return nil, false, "", fmt.Errorf("omnistore list continuation did not advance")
		}
		next = strings.TrimPrefix(next, s.prefix)
	} else {
		next = ""
	}
	return objects, more, next, nil
}

func (s *omnistoreStorage) Shutdown() {
	if s != nil && s.client != nil {
		_ = s.client.Close()
	}
	if s != nil && s.metrics != nil {
		s.metrics.close()
	}
}

func mapOmniError(err error) error {
	if errors.Is(err, omnistore.ErrNotFound) {
		return os.ErrNotExist
	}
	return err
}

func isJuiceFSChunkKey(key string) bool {
	return strings.HasPrefix(key, "chunks/") || strings.Contains(key, "/chunks/")
}

// juiceFSChunkSize returns the logical size encoded in a JuiceFS chunk key.
// JuiceFS uses ..._<chunk-index>_<block-size> for its ordinary, uncompressed
// chunk objects.  The size is part of the key because the cached chunk store
// already knows the last block's exact length, so querying OmniStore's Stat
// endpoint before every range read is redundant for this path.
//
// Other keys discover their physical size through Stat.
func juiceFSChunkSize(key string) (int64, bool) {
	if !isJuiceFSChunkKey(key) {
		return 0, false
	}
	separator := strings.LastIndexByte(key, '_')
	if separator < 0 || separator == len(key)-1 {
		return 0, false
	}
	size, err := strconv.ParseInt(key[separator+1:], 10, 64)
	if err != nil || size <= 0 || size > int64(omnistore.MaxChunkSize) {
		return 0, false
	}
	return size, true
}

type omniStoreEndpoint struct {
	monitors []string
	poolID   uint64
	prefix   string
}

// parseOmniStoreEndpoint parses the MVP endpoint format:
//
//	omnistore://pool-name[/key-prefix]?pool-id=1&mon=host1:3333,host2:3333
//
// The pool name is currently informational. pool-id is required because the
// current SDK does not provide a pool-name lookup API. The optional path is a
// key namespace; the normal JuiceFS mount path adds its volume prefix with
// WithPrefix.
// mon/monitor/monitors may be repeated and may contain comma-separated Monitor
// addresses.
func parseOmniStoreEndpoint(endpoint string) (omniStoreEndpoint, error) {
	if endpoint == "" {
		return omniStoreEndpoint{}, fmt.Errorf("omnistore endpoint is empty")
	}
	raw := endpoint
	if !strings.Contains(raw, "://") {
		raw = "omnistore://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return omniStoreEndpoint{}, fmt.Errorf("parse omnistore endpoint %q: %w", endpoint, err)
	}
	if u.Scheme != "omnistore" {
		return omniStoreEndpoint{}, fmt.Errorf("unsupported omnistore endpoint scheme %q", u.Scheme)
	}

	q := u.Query()
	poolValue := q.Get("pool-id")
	if poolValue == "" {
		poolValue = q.Get("pool_id")
	}
	if poolValue == "" {
		return omniStoreEndpoint{}, fmt.Errorf("omnistore endpoint requires pool-id")
	}
	poolID, err := strconv.ParseUint(poolValue, 10, 64)
	if err != nil || poolID == 0 {
		return omniStoreEndpoint{}, fmt.Errorf("invalid omnistore pool-id %q", poolValue)
	}

	var monitors []string
	for _, name := range []string{"mon", "monitor", "monitors"} {
		for _, value := range q[name] {
			for _, monitor := range strings.Split(value, ",") {
				monitor = strings.TrimSpace(monitor)
				if monitor != "" {
					monitors = append(monitors, monitor)
				}
			}
		}
	}
	if len(monitors) == 0 {
		return omniStoreEndpoint{}, fmt.Errorf("omnistore endpoint requires at least one mon")
	}

	prefix := strings.Trim(u.Path, "/")
	if prefix != "" {
		prefix += "/"
	}
	return omniStoreEndpoint{monitors: monitors, poolID: poolID, prefix: prefix}, nil
}

func newOmniStore(endpoint, _accessKey, _secretKey, _token string) (ObjectStorage, error) {
	parsed, err := parseOmniStoreEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	connections := 0
	if value := os.Getenv("OMNISTORE_SDK_CONNECTIONS_PER_OSD"); value != "" {
		connections, err = strconv.Atoi(value)
		if err != nil || connections < 1 || connections > 64 {
			return nil, fmt.Errorf("OMNISTORE_SDK_CONNECTIONS_PER_OSD must be between 1 and 64")
		}
	}
	metrics, err := newOmniSDKMetrics(os.Getenv("OMNISTORE_SDK_METRICS_ADDR"))
	if err != nil {
		return nil, fmt.Errorf("create omnistore metrics endpoint: %w", err)
	}
	cfg := omnistore.Config{
		Monitors: parsed.monitors, PoolID: parsed.poolID,
		RequestTimeout: 60 * time.Second, MaxRetries: 5,
		ConnectionsPerOSD: connections,
		DataTransport:     os.Getenv("OMNISTORE_SDK_DATA_TRANSPORT"),
	}
	if metrics != nil {
		cfg.MetricsRegisterer = metrics.registry
	}
	client, err := omnistore.New(cfg)
	if err != nil {
		if metrics != nil {
			metrics.close()
		}
		return nil, fmt.Errorf("create omnistore client: %w", err)
	}
	return &omnistoreStorage{client: client, poolID: parsed.poolID, prefix: parsed.prefix, endpoint: endpoint, metrics: metrics}, nil
}

func init() { Register("omnistore", newOmniStore) }
