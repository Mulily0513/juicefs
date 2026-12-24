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

package chunk

import (
	"context"
	"fmt"
	"strings"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"github.com/prometheus/client_golang/prometheus"
)

type omniPhysicalStore struct {
	data       *storage.Store
	hashPrefix bool
}

type physicalChunkStore struct {
	*cachedStore
}

func NewOmniChunkStore(data *storage.Store, namespace string, config Config, reg prometheus.Registerer) (PhysicalChunkStore, error) {
	if data == nil || namespace == "" {
		return nil, syscall.EINVAL
	}
	if config.BlockSize < 1024 || config.BlockSize > int(storage.MaxChunkSize) || chunkSize%config.BlockSize != 0 {
		return nil, fmt.Errorf("invalid Omni block size: %d", config.BlockSize)
	}
	compression := strings.ToLower(config.Compress)
	if (compression != "" && compression != "none") || config.Writeback {
		return nil, fmt.Errorf("Omni physical blocks require compression and writeback to be disabled")
	}
	config.SelfCheck(data.CacheNamespace(namespace))
	physical := &omniPhysicalStore{data: data, hashPrefix: config.HashPrefix}
	return &physicalChunkStore{newCachedStore(nil, physical, config, reg)}, nil
}

func (store *physicalChunkStore) NewPhysicalReader(length int, blocks []uint64) Reader {
	return &rSlice{length: length, store: store.cachedStore, physicalBlocks: blocks}
}

func (store *physicalChunkStore) ObservePhysicalRead(kind PhysicalReadKind, size int) {
	reasons := [...]storage.FallbackReason{PhysicalReadLogicalBoundary: storage.LogicalBoundary, PhysicalReadPending: storage.PendingRead, PhysicalReadCompaction: storage.CompactionRead, PhysicalReadSliceSubrange: storage.SliceSubrange}
	if int(kind) < len(reasons) {
		store.physical.data.ObserveFallback(reasons[kind], size)
	}
}

func (store *physicalChunkStore) visitPhysicalCache(size uint32, blocks []uint64, parts []Range, visit func(*rSlice, int, string) error) error {
	reader := &rSlice{length: int(size), store: store.cachedStore, physicalBlocks: blocks}
	for _, index := range reader.blockIndexes(parts) {
		if index >= len(blocks) || blocks[index] == 0 {
			return syscall.EIO
		}
		if err := visit(reader, index, reader.key(index)); err != nil {
			return err
		}
	}
	return nil
}

func (store *physicalChunkStore) FillPhysicalCache(ctx context.Context, size uint32, blocks []uint64, parts []Range) error {
	if !store.conf.CacheEnabled() {
		return nil
	}
	return store.visitPhysicalCache(size, blocks, parts, func(reader *rSlice, index int, key string) error {
		if _, exists := store.bcache.exist(key); exists {
			return nil
		}
		page := NewOffPage(reader.blockSize(index))
		defer page.Release()
		block, err := store.group.Execute(key, func() (*Page, error) {
			store.physical.data.ObserveFallback(storage.CacheFill, len(page.Data))
			page.Acquire()
			_, err := store.getPhysical(ctx, blocks[index], 0, page.Data)
			return page, err
		})
		if err == nil {
			store.bcache.cache(key, block, false, !store.conf.OSCache)
		}
		block.Release()
		return err
	})
}

func (store *physicalChunkStore) EvictPhysicalCache(size uint32, blocks []uint64, parts []Range) error {
	return store.visitPhysicalCache(size, blocks, parts, func(_ *rSlice, _ int, key string) error {
		store.bcache.remove(key, false)
		return nil
	})
}

func (store *physicalChunkStore) CheckPhysicalCache(size uint32, blocks []uint64, parts []Range, handler func(bool, string, int)) error {
	return store.visitPhysicalCache(size, blocks, parts, func(reader *rSlice, index int, key string) error {
		location, exists := store.bcache.exist(key)
		handler(exists, location, reader.blockSize(index))
		return nil
	})
}

func (store *omniPhysicalStore) cacheKey(id uint64, size int) string {
	return storage.CacheKey(id, size, store.hashPrefix)
}

func (store *physicalChunkStore) RemovePhysicalBlocks(ctx context.Context, blocks []uint64) error {
	for _, id := range blocks {
		if id == 0 {
			return syscall.EINVAL
		}
	}
	for _, id := range blocks {
		request, cancel := context.WithTimeout(ctx, store.conf.PutTimeout)
		err := store.physical.data.Delete(request, id)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

type physicalWriteBuffers map[int]*storage.WriteBuffer

func (s *wSlice) observePhysicalIngress(size int) {
	s.store.physical.data.ObservePayload(storage.IngressCopy, size)
}

func (s *wSlice) observePhysicalPageCopy(size int) {
	s.store.physical.data.ObservePayload(storage.PageCopy, size)
}

func (s *wSlice) writePhysicalBlock(index, offset int, source []byte, allowLease bool) (int, error) {
	if s.pages[index] != nil {
		return 0, nil
	}
	buffer := s.physicalWrites[index]
	if buffer == nil {
		initial := min(len(source), s.store.conf.BlockSize-offset)
		if !allowLease || offset != 0 || initial < min(128<<10, s.store.conf.BlockSize) {
			s.store.physical.data.ObserveFallback(storage.SmallWrite, initial)
			return 0, nil
		}
		var err error
		buffer, err = s.store.physical.data.AcquireWriteBuffer(context.Background(), uint32(s.store.conf.BlockSize))
		if err != nil || buffer == nil {
			return 0, err
		}
		if s.physicalWrites == nil {
			s.physicalWrites = make(physicalWriteBuffers)
		}
		s.physicalWrites[index] = buffer
	}
	var written int
	err := buffer.WithWritableBytes(func(data []byte) error {
		written = copy(data[offset:], source)
		return nil
	})
	return written, err
}

func (s *wSlice) uploadPhysical(ctx context.Context, index int, block *Page) error {
	defer block.Release()
	return s.putPhysical(ctx, index, len(block.Data), func(request context.Context) (uint64, error) {
		return s.store.physical.data.Put(request, block.Data)
	})
}

func (s *wSlice) uploadPhysicalBuffer(ctx context.Context, index, size int, buffer *storage.WriteBuffer) error {
	return s.putPhysical(ctx, index, size, func(request context.Context) (uint64, error) {
		return s.store.physical.data.PutWriteBuffer(request, buffer, uint32(size))
	})
}

func (s *wSlice) putPhysical(ctx context.Context, index, size int, put func(context.Context) (uint64, error)) error {
	store := s.store
	store.currentUpload <- struct{}{}
	defer func() { <-store.currentUpload }()
	if store.upLimit != nil {
		store.upLimit.Wait(int64(size))
	}
	request, cancel := context.WithTimeout(ctx, store.conf.PutTimeout)
	defer cancel()
	started := time.Now()
	id, err := put(request)
	store.observePhysical("PUT", size, started, err)
	if err != nil {
		return err
	}
	s.physicalBlocks[index] = id
	return nil
}

func (s *wSlice) drainPhysicalWrites() {
	for s.pendings > 0 {
		if err := <-s.errors; err != nil && s.uploadError == nil {
			s.uploadError = err
		}
		s.pendings--
	}
}

func (s *wSlice) PhysicalBlocks() ([]uint64, error) {
	if s.store.physical == nil || !s.finished {
		return nil, syscall.EINVAL
	}
	count := (s.length + s.store.conf.BlockSize - 1) / s.store.conf.BlockSize
	blocks := s.physicalBlocks[:count]
	for _, id := range blocks {
		if id == 0 {
			return nil, syscall.EIO
		}
	}
	return blocks, nil
}

func (s *rSlice) readPhysical(ctx context.Context, page *Page, index, off int, key string) (int, error) {
	if off != 0 || len(page.Data) != s.blockSize(index) {
		return s.store.getPhysical(ctx, s.physicalBlocks[index], uint32(off), page.Data)
	}
	block, err := s.store.group.Execute(key, func() (*Page, error) {
		page.Acquire()
		_, err := s.store.getPhysical(ctx, s.physicalBlocks[index], 0, page.Data)
		if err == nil && s.store.shouldCache(len(page.Data)) {
			s.store.physical.data.ObserveFallback(storage.CacheFill, len(page.Data))
			s.store.bcache.cache(key, page, false, !s.store.conf.OSCache)
		}
		return page, err
	})
	defer block.Release()
	if err != nil {
		return 0, err
	}
	if block != page {
		s.store.physical.data.ObservePayload(storage.PageCopy, copy(page.Data, block.Data))
	}
	return len(page.Data), nil
}

func (store *cachedStore) getPhysical(ctx context.Context, id uint64, off uint32, dst []byte) (int, error) {
	request, cancel := context.WithTimeout(ctx, store.conf.GetTimeout)
	defer cancel()
	select {
	case store.currentDownload <- struct{}{}:
		defer func() { <-store.currentDownload }()
	case <-request.Done():
		return 0, request.Err()
	}
	if store.downLimit != nil {
		store.downLimit.Wait(int64(len(dst)))
	}
	started := time.Now()
	n, err := store.physical.data.ReadAt(request, id, off, dst)
	store.observePhysical("GET", n, started, err)
	return n, err
}

func (s *rSlice) BorrowPage(ctx context.Context, off, size int) (*Page, error) {
	store := s.store
	if store.physical == nil || off < 0 || off > s.length || size <= 0 || size > s.length-off {
		return nil, nil
	}
	index := s.index(off)
	blockOff := off % store.conf.BlockSize
	if size > s.blockSize(index)-blockOff || index >= len(s.physicalBlocks) || s.physicalBlocks[index] == 0 {
		store.physical.data.ObserveFallback(storage.PhysicalBoundary, size)
		return nil, nil
	}
	if store.conf.CacheEnabled() {
		if _, exists := store.bcache.exist(s.key(index)); exists {
			return nil, nil
		}
	}
	request, cancel := context.WithTimeout(ctx, store.conf.GetTimeout)
	defer cancel()
	select {
	case store.currentDownload <- struct{}{}:
		defer func() { <-store.currentDownload }()
	case <-request.Done():
		return nil, request.Err()
	}
	if store.downLimit != nil {
		store.downLimit.Wait(int64(size))
	}
	started := time.Now()
	data, release, err := store.physical.data.BorrowRead(request, s.physicalBlocks[index], uint32(blockOff), uint32(size))
	if err != nil || data != nil {
		store.observePhysical("GET", len(data), started, err)
	}
	if release == nil {
		if data == nil {
			return nil, err
		}
		if blockOff == 0 && size == s.blockSize(index) && store.conf.CacheEnabled() && store.shouldCache(size) {
			page := NewPage(data)
			store.physical.data.ObserveFallback(storage.CacheFill, size)
			store.bcache.cache(s.key(index), page, false, !store.conf.OSCache)
			return page, nil
		}
		return NewPage(data), nil
	}
	if blockOff == 0 && size == s.blockSize(index) && store.conf.CacheEnabled() && store.shouldCache(size) {
		store.physical.data.ObserveFallback(storage.CacheFill, size)
		cached := NewOffPage(size)
		store.physical.data.ObservePayload(storage.CacheAdmissionCopy, copy(cached.Data, data))
		store.bcache.cache(s.key(index), cached, false, !store.conf.OSCache)
		cached.Release()
	}
	store.physical.data.ObservePayload(storage.BorrowedPage, len(data))
	return newOwnedPage(data, release), nil
}

func (store *cachedStore) observePhysical(operation string, bytes int, started time.Time, err error) {
	store.objectReqsHistogram.WithLabelValues(operation, object.DefaultStorageClass).Observe(time.Since(started).Seconds())
	store.objectDataBytes.WithLabelValues(operation, object.DefaultStorageClass).Add(float64(bytes))
	if err != nil {
		store.objectReqErrors.Add(1)
	}
}
