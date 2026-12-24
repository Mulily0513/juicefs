/*
 * JuiceFS, Copyright 2023 Juicedata, Inc.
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

package cmd

import (
	"context"
	"errors"
	"fmt"
	"path"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/omnistore/bulk"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/prometheus/client_golang/prometheus"
)

func (j *juiceFS) publishPacked(ctx context.Context, prefix string, packed *packing.PackedChunk, files []object.Object) []error {
	caller := meta.WrapWithoutCancel(ctx, pid, uid, []uint32{gid})
	return bulk.Publish(caller, j.packedWriter, packed, files, utils.ErrSkipped, func(ctx meta.Context, file object.Object, ref storage.PackedSlice, entry packing.PackedEntry) error {
		return j.publishPackedFile(ctx, prefix+file.Key(), file.Mtime(), meta.Slice{Id: ref.Id, Size: ref.Size, Off: entry.Offset, Len: entry.Length})
	})
}

func (j *juiceFS) publishPackedFile(ctx meta.Context, key string, mtime time.Time, slice meta.Slice) error {
	if key == "" || vfs.IsSpecialName(key) {
		return utils.ErrSkipped
	}
	name, parentPath := path.Base(key), path.Dir(j.path(key))
	parent, status := j.jfs.Stat(ctx, parentPath)
	if status == syscall.ENOENT {
		if status = j.jfs.MkdirAll(ctx, parentPath, 0777, j.umask); status == 0 {
			parent, status = j.jfs.Stat(ctx, parentPath)
		}
	}
	if status != 0 {
		return status
	}
	_, err := j.packingJournal.PublishPackingFile(ctx, parent.Inode(), name, 0666, j.umask, mtime, slice)
	if errors.Is(err, syscall.EEXIST) {
		return utils.ErrSkipped
	}
	if err == nil {
		j.jfs.InvalidateEntry(parent.Inode(), name)
	}
	return err
}

func openJFSData(format *meta.Format, metaCli meta.Meta, chunkConf *chunk.Config, bulkPacking bool, registerer prometheus.Registerer) (chunk.ChunkStore, func(), *storage.PackedChunkWriter[meta.Context], meta.PackingJournal, error) {
	if bulkPacking && !format.IsOmniPacking() {
		return nil, nil, nil, nil, fmt.Errorf("--pack-small-files requires a TiKV + Omni volume created with --omni-packing")
	}
	if !bulkPacking || !format.IsOmniPhysical() {
		store, _, closeData, err := openVolumeDataWithReload(format, metaCli, chunkConf, nil, nil)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("object storage: %w", err)
		}
		return store, closeData, nil, nil, nil
	}
	store, native, closeData, err := openOmniVolume(format, chunkConf, registerer)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("object storage: %w", err)
	}
	packingJournal, _ := metaCli.(meta.PackingJournal)
	packedWriter, err := storage.NewPackedChunkWriter(native, packingJournal, chunkConf.BlockSize, rebindPackingContext)
	if err != nil {
		closeData()
		return nil, nil, nil, nil, fmt.Errorf("initialize packed writer: %w", err)
	}
	return store, closeData, packedWriter, packingJournal, nil
}
