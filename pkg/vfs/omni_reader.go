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
	"context"
	"syscall"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
)

func observeOmniSliceCopy(physical chunk.PhysicalChunkStore, slice meta.Slice, backing meta.SliceStorage, size int) {
	if backing.Pending != nil || backing.SharedSize != 0 || slice.Off != 0 || slice.Len < slice.Size {
		if observer, ok := physical.(chunk.PhysicalReadObserver); ok {
			kind := chunk.PhysicalReadSliceSubrange
			if backing.Pending != nil {
				kind = chunk.PhysicalReadPending
			}
			observer.ObservePhysicalRead(kind, size)
		}
	}
}

func omniSliceReader(physical chunk.PhysicalChunkStore, s *meta.Slice, buf []byte, off int, backing meta.SliceStorage) (chunk.Reader, int, error) {
	if backing.Pending != nil {
		start := off + int(s.Off)
		if start < 0 || start > len(backing.Pending) || len(buf) > len(backing.Pending)-start {
			return nil, off, syscall.EIO
		}
		copy(buf, backing.Pending[start:])
		return nil, off, nil
	}
	if len(backing.Blocks) == 0 {
		return nil, off, syscall.EIO
	}
	length := s.Size
	if backing.SharedSize != 0 {
		length = backing.SharedSize
		off += int(backing.SharedOffset)
	}
	return physical.NewPhysicalReader(int(length), backing.Blocks), off, nil
}

func (r *dataReader) omniSliceMaps(ctx context.Context, slices []meta.Slice, offset uint32, size int) (map[uint64]meta.SliceStorage, syscall.Errno) {
	var maps map[uint64]meta.SliceStorage
	if _, ok := r.store.(chunk.PhysicalChunkStore); ok && size != 0 {
		var first, last int
		var pos uint64
		end := uint64(offset) + uint64(size)
		for last < len(slices) && pos < end {
			pos += uint64(slices[last].Len)
			last++
			if pos <= uint64(offset) {
				first = last
			}
		}
		var err syscall.Errno
		maps, err = r.m.ReadSliceStorage(meta.WrapContext(ctx), slices[first:last])
		return maps, err
	}
	return nil, 0
}

func (r *dataReader) readPhysicalPage(ctx context.Context, slices []meta.Slice, offset uint32, size int) (*chunk.Page, int) {
	if size == 0 {
		return nil, 0
	}
	maps, status := r.omniSliceMaps(ctx, slices, offset, size)
	if status != 0 {
		return nil, 0
	}
	physical := r.store.(chunk.PhysicalChunkStore)
	var position uint64
	for _, slice := range slices {
		end := position + uint64(slice.Len)
		if uint64(offset) >= end {
			position = end
			continue
		}
		backing := maps[slice.Id]
		if uint64(offset)+uint64(size) > end {
			if observer, ok := physical.(chunk.PhysicalReadObserver); ok {
				observer.ObservePhysicalRead(chunk.PhysicalReadLogicalBoundary, size)
			}
		}
		if slice.Id != 0 && uint64(offset)+uint64(size) <= end && backing.Pending == nil && len(backing.Blocks) != 0 {
			start := uint64(offset) - position + uint64(slice.Off)
			length := slice.Size
			if backing.SharedSize != 0 {
				length = backing.SharedSize
				start += uint64(backing.SharedOffset)
			}
			if start+uint64(size) <= uint64(length) {
				if borrower, ok := physical.NewPhysicalReader(int(length), backing.Blocks).(chunk.PageBorrower); ok {
					page, err := borrower.BorrowPage(ctx, int(start), size)
					if err != nil {
						return nil, 0
					}
					if page != nil {
						if !page.HasExternalOwner() {
							observeOmniSliceCopy(physical, slice, backing, size)
						}
						return page, size
					}
				}
			}
		}
		break
	}
	page := chunk.NewOffPage(size)
	return page, r.readMapped(ctx, page, slices, offset, maps)
}
