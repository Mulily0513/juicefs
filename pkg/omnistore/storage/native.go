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
	"io"
	"syscall"

	sdk "omnistorage/sdk/go"
)

const MaxChunkSize = sdk.MaxChunkSize

type Store struct {
	client sdk.NativeClient
	poolID uint64
}

func New(client sdk.NativeClient, poolID uint64) (*Store, error) {
	if client == nil || poolID == 0 {
		return nil, syscall.EINVAL
	}
	return &Store{client: client, poolID: poolID}, nil
}

func (store *Store) ref(id uint64) sdk.NativeChunkRef {
	return sdk.NativeChunkRef{PoolID: store.poolID, ChunkID: sdk.ChunkID(id)}
}

func (store *Store) Put(ctx context.Context, data []byte) (uint64, error) {
	ref, err := store.client.PutChunk(ctx, store.poolID, data)
	if err == nil && (ref.ChunkID == 0 || ref.PoolID != store.poolID) {
		err = syscall.EIO
	}
	return uint64(ref.ChunkID), err
}

func (store *Store) ReadAt(ctx context.Context, id uint64, off uint32, dst []byte) (int, error) {
	n, err := store.client.ReadAt(ctx, store.ref(id), off, dst)
	if n != len(dst) && (err == nil || err == io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (store *Store) Delete(ctx context.Context, id uint64) error {
	return store.client.DeleteChunk(ctx, store.ref(id))
}
