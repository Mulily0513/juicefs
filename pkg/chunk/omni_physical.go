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

func (s *wSlice) uploadPhysical(ctx context.Context, index int, block *Page) error {
	defer block.Release()
	store := s.store
	store.currentUpload <- struct{}{}
	defer func() { <-store.currentUpload }()
	if store.upLimit != nil {
		store.upLimit.Wait(int64(len(block.Data)))
	}
	request, cancel := context.WithTimeout(ctx, store.conf.PutTimeout)
	defer cancel()
	started := time.Now()
	id, err := store.physical.data.Put(request, block.Data)
	store.observePhysical("PUT", len(block.Data), started, err)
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
			s.store.bcache.cache(key, page, false, !s.store.conf.OSCache)
		}
		return page, err
	})
	defer block.Release()
	if err != nil {
		return 0, err
	}
	if block != page {
		copy(page.Data, block.Data)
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

func (store *cachedStore) observePhysical(operation string, bytes int, started time.Time, err error) {
	store.objectReqsHistogram.WithLabelValues(operation, object.DefaultStorageClass).Observe(time.Since(started).Seconds())
	store.objectDataBytes.WithLabelValues(operation, object.DefaultStorageClass).Add(float64(bytes))
	if err != nil {
		store.objectReqErrors.Add(1)
	}
}
