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

package meta

import (
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/omnistore/layout"
)

func (m *baseMeta) ReadPhysicalBlocks(ctx Context, slices []Slice) (map[uint64][]uint64, syscall.Errno) {
	storage, st := m.ReadSliceStorage(ctx, slices)
	if st != 0 || len(storage) == 0 {
		return nil, st
	}
	result := make(map[uint64][]uint64, len(storage))
	for id, source := range storage {
		if len(source.Blocks) == 0 || source.SharedSize != 0 {
			return nil, syscall.EIO
		}
		result[id] = source.Blocks
	}
	return result, 0
}

func (m *baseMeta) ReadSliceStorage(ctx Context, slices []Slice) (map[uint64]SliceStorage, syscall.Errno) {
	blockKiB := m.getFormat().BlockSize
	if blockKiB < 1 || blockKiB > 4096 {
		return nil, syscall.EINVAL
	}
	blockBytes := uint32(blockKiB) * 1024
	ids := make([]uint64, 0, len(slices))
	sizes := make(map[uint64]uint32, len(slices))
	for _, slice := range slices {
		if slice.Id == 0 {
			continue
		}
		if !validPhysicalSlice(slice) {
			return nil, syscall.EIO
		}
		if size, ok := sizes[slice.Id]; ok {
			if size != slice.Size {
				return nil, syscall.EIO
			}
			continue
		}
		ids = append(ids, slice.Id)
		sizes[slice.Id] = slice.Size
	}
	if len(ids) == 0 {
		return nil, 0
	}
	if m.getFormat().IsOmniPending() {
		return m.en.(*kvMeta).readPackingStorage(ctx, ids, sizes)
	}
	values, err := m.en.doReadPhysicalBlocks(ctx, ids)
	if err != nil {
		return nil, errno(err)
	}
	result := make(map[uint64]SliceStorage, len(ids))
	for index, id := range ids {
		count := int(1 + (sizes[id]-1)/blockBytes)
		blocks, st := layout.DecodeBlocks(values[index], count)
		if st != 0 {
			return nil, st
		}
		result[id] = SliceStorage{Blocks: blocks}
	}
	return result, 0
}

func (m *baseMeta) WritePhysicalSlice(ctx Context, inode Ino, indx uint32, off uint32, slice Slice, blocks []uint64, mtime time.Time) syscall.Errno {
	if len(blocks) == 0 {
		return syscall.EINVAL
	}
	return m.write(ctx, inode, indx, off, slice, blocks, mtime)
}

func (m *baseMeta) WritePendingSlice(ctx Context, inode Ino, slice Slice, data []byte, mtime time.Time) syscall.Errno {
	if !m.getFormat().IsOmniPending() {
		return syscall.ENOTSUP
	}
	if len(data) == 0 || len(data) > PendingMaxFileSize || slice.Id == 0 || slice.Off != 0 ||
		slice.Size != slice.Len || int(slice.Len) != len(data) {
		return syscall.EINVAL
	}
	return m.writeSlice(ctx, inode, 0, 0, slice, nil, data, mtime)
}

func (m *baseMeta) reclaimPhysicalSlice(id uint64, size uint32) error {
	blockKiB := m.getFormat().BlockSize
	if id == 0 || size == 0 || size > ChunkSize || blockKiB < 1 || blockKiB > 4096 {
		return syscall.EINVAL
	}
	encoded, err := m.en.doReadPhysicalReclaim(Background(), id, size)
	if err != nil || encoded == nil {
		return err
	}
	if m.getFormat().IsOmniPending() {
		_, redirected := layout.DecodeAlias(encoded, size)
		if _, pending := layout.PendingPayload(encoded); pending || redirected {
			return m.en.doDeleteSlice(id, size, encoded)
		}
	}
	blocks, st := layout.DecodeBlocks(encoded, int(1+(size-1)/(uint32(blockKiB)*1024)))
	if st != 0 {
		return st
	}
	if err := m.newMsg(DeletePhysicalBlocks, blocks); err != nil {
		return err
	}
	return m.en.doDeleteSlice(id, size, encoded)
}
