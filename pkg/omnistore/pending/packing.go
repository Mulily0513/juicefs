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

package pending

import (
	"bytes"
	"context"
	"errors"
	"github.com/juicedata/juicefs/pkg/omnistore/journal"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"io"
	"sync"
	"syscall"
)

type Source[C context.Context, Inode ~uint64] interface {
	ListPendingFiles(C, uint64, int) ([]journal.PendingFile[Inode], uint64, error)
	ReadPendingFile(C, journal.PendingFile[Inode]) ([]byte, error)
}

func Run[C context.Context, Inode ~uint64](ctx context.Context, source Source[C, Inode], writer *storage.PackedChunkWriter[C], wrap func(context.Context) C, publish func(C, journal.PendingFile[Inode], storage.PackedSlice, packing.PackedEntry) error, report func(uint64, uint64, uint64)) error {
	engine, err := packing.NewEngine(ctx, packing.EngineConfig{Allocate: writer.Allocate})
	if err != nil {
		return err
	}
	var lock sync.Mutex
	queued := make(map[uint64]journal.PendingFile[Inode])
	take := func(id uint64) journal.PendingFile[Inode] {
		lock.Lock()
		defer lock.Unlock()
		file := queued[id]
		delete(queued, id)
		return file
	}
	finished := make(chan error, 1)
	go func() {
		var firstError error
		var migrated, stale, failed uint64
		account := func(err error) {
			switch {
			case err == nil:
				migrated++
			case errors.Is(err, syscall.ESTALE):
				stale++
			default:
				failed++
				if firstError == nil {
					firstError = err
				}
			}
		}
		for result := range engine.Results() {
			if result.Err != nil {
				take(result.FileID)
				account(result.Err)
				continue
			}
			fileIDs := result.Chunk.Files
			files := make([]journal.PendingFile[Inode], len(fileIDs))
			for index, entry := range fileIDs {
				files[index] = take(entry.FileID)
			}
			packed, layout, err := writer.Write(wrap(ctx), result.Chunk)
			if err != nil {
				for range files {
					account(err)
				}
				continue
			}
			for index, entry := range layout {
				account(publish(wrap(ctx), files[index], packed, entry))
			}
			if err := writer.Close(wrap(ctx), packed.Id); err != nil && firstError == nil {
				firstError = err
			}
		}
		report(migrated, stale, failed)
		finished <- firstError
	}()
	var after uint64
	for {
		if err = ctx.Err(); err != nil {
			break
		}
		var page []journal.PendingFile[Inode]
		var next uint64
		page, next, err = source.ListPendingFiles(wrap(ctx), after, 256)
		if err != nil {
			break
		}
		for _, file := range page {
			lock.Lock()
			queued[file.SliceID] = file
			lock.Unlock()
			if err = engine.Submit(ctx, packing.File{ID: file.SliceID, Size: file.Size, Open: func(readCtx context.Context) (io.ReadCloser, error) {
				data, err := source.ReadPendingFile(wrap(readCtx), file)
				if err != nil {
					return nil, err
				}
				return io.NopCloser(bytes.NewReader(data)), nil
			}}); err != nil {
				take(file.SliceID)
				break
			}
		}
		if err != nil || next == 0 {
			break
		}
		after = next
	}
	closeErr := engine.Close()
	return errors.Join(err, closeErr, <-finished)
}
