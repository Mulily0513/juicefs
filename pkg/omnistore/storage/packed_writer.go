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

package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/omnistore/journal"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	omnistore "omnistorage/sdk/go"
)

type PackedSlice struct {
	Id   uint64
	Size uint32
}

type PackedChunkWriter[C context.Context] struct {
	client  omnistore.NativeIntentClient
	store   *Store
	journal journal.Upload[C]
	poolID  uint64
	rebind  func(context.Context, C) C
}

func NewPackedChunkWriter[C context.Context](store *Store, upload journal.Upload[C], blockSize int, rebind func(context.Context, C) C) (*PackedChunkWriter[C], error) {
	if store == nil || upload == nil || blockSize != int(packing.ChunkCapacity) {
		return nil, syscall.ENOTSUP
	}
	client, ok := store.client.(omnistore.NativeIntentClient)
	if !ok {
		return nil, syscall.ENOTSUP
	}
	return &PackedChunkWriter[C]{client: client, store: store, journal: upload, poolID: store.poolID, rebind: rebind}, nil
}

func (writer *PackedChunkWriter[C]) Allocate(ctx context.Context, size uint32) (packing.PayloadBuffer, error) {
	return acquireWriteLease(ctx, writer.client, size)
}

func (writer *PackedChunkWriter[C]) Write(ctx C, packed *packing.PackedChunk) (result PackedSlice, layout []packing.PackedEntry, err error) {
	if packed == nil {
		return result, nil, syscall.EINVAL
	}
	defer packed.Release()
	size := packed.Size()
	if size == 0 || size > packing.ChunkCapacity || len(packed.Files) == 0 {
		return result, nil, syscall.EINVAL
	}
	sliceID, err := writer.journal.BeginPackingUpload(ctx, size)
	if err != nil {
		return result, nil, fmt.Errorf("begin packed upload: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, writer.Close(ctx, sliceID))
		}
	}()
	var registered journal.PackingAttempt
	register := func(attemptCtx context.Context, attempt omnistore.NativeWriteAttempt) error {
		if attempt.Ref.PoolID != writer.poolID || attempt.Ref.ChunkID == 0 {
			return syscall.EINVAL
		}
		entry := journal.PackingAttempt{PoolID: attempt.Ref.PoolID, ChunkID: uint64(attempt.Ref.ChunkID), PGID: attempt.PGID, Epoch: attempt.Epoch, OSDIDs: attempt.OSDIDs}
		if err := writer.journal.RegisterPackingAttempt(writer.rebind(attemptCtx, ctx), sliceID, entry); err != nil {
			return err
		}
		registered = entry
		return nil
	}
	var ref omnistore.NativeChunkRef
	if packed.Buffer != nil {
		client, ok := writer.client.(omnistore.NativeWriteLeaseClient)
		if !ok {
			return result, nil, syscall.ENOTSUP
		}
		ref, err = client.PutChunkLeaseWithIntent(ctx, writer.poolID, packed.Buffer, size, register)
	} else {
		ref, err = writer.client.PutChunkWithIntent(ctx, writer.poolID, packed.Data, register)
	}
	if err != nil {
		return result, nil, fmt.Errorf("write packed slice %d: %w", sliceID, err)
	}
	if registered.ChunkID == 0 || ref.PoolID != registered.PoolID || uint64(ref.ChunkID) != registered.ChunkID {
		return result, nil, fmt.Errorf("packed slice %d: successful write was not registered: %w", sliceID, syscall.EIO)
	}
	if err := writer.journal.AdoptPackingAttempt(ctx, sliceID, registered); err != nil {
		return result, nil, fmt.Errorf("adopt packed slice %d: %w", sliceID, err)
	}
	if writer.store != nil {
		stage := PackingBufferFallback
		if packed.Buffer != nil {
			stage = PackingLease
		}
		writer.store.ObservePayload(stage, int(size))
	}
	return PackedSlice{Id: sliceID, Size: size}, slices.Clone(packed.Files), nil
}

func (writer *PackedChunkWriter[C]) Close(ctx C, sliceID uint64) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := writer.journal.ClosePackingUpload(writer.rebind(cleanup, ctx), sliceID); err != nil {
		return fmt.Errorf("close packed slice %d: %w", sliceID, err)
	}
	return nil
}
