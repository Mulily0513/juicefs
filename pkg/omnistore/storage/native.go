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
	"io"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	sdk "omnistorage/sdk/go"
)

const MaxChunkSize = sdk.MaxChunkSize

type PayloadStage int

const (
	IngressCopy PayloadStage = iota
	PageCopy
	CacheAdmissionCopy
	BorrowedPage
	PackingLease
	PackingBufferFallback
	payloadStages
)

type Store struct {
	client   sdk.NativeClient
	poolID   uint64
	borrowed atomic.Bool
	payload  [payloadStages]prometheus.Counter
}

func (store *Store) RegisterMetrics(reg prometheus.Registerer) error {
	if reg == nil {
		return nil
	}
	counters := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "omnistore_juicefs_payload_path_bytes_total",
		Help: "JuiceFS logical payload bytes copied or transferred by stage.",
	}, []string{"stage"})
	if err := reg.Register(counters); err != nil {
		return err
	}
	for index, stage := range [payloadStages]string{"ingress_copy", "page_copy", "cache_admission_copy", "borrowed_page", "packing_lease", "packing_buffer_fallback"} {
		store.payload[index] = counters.WithLabelValues(stage)
	}
	return nil
}

func (store *Store) ObservePayload(stage PayloadStage, size int) {
	if counter := store.payload[stage]; counter != nil && size > 0 {
		counter.Add(float64(size))
	}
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
	return store.putResult(ref, err)
}

type WriteBuffer struct {
	lease sdk.ChunkWriteLease
}

func (buffer *WriteBuffer) WithWritableBytes(fill func([]byte) error) error {
	return buffer.lease.WithWritableBytes(fill)
}

func (buffer *WriteBuffer) Close() { buffer.lease.Close() }

func (store *Store) AcquireWriteBuffer(ctx context.Context, size uint32) (*WriteBuffer, error) {
	lease, err := acquireWriteLease(ctx, store.client, size)
	if lease == nil || err != nil {
		return nil, err
	}
	return &WriteBuffer{lease: lease}, nil
}

func acquireWriteLease(ctx context.Context, client sdk.NativeClient, size uint32) (sdk.ChunkWriteLease, error) {
	writer, ok := client.(sdk.NativeWriteLeaseClient)
	if !ok {
		return nil, nil
	}
	lease, err := writer.AcquireWriteBuffer(ctx, size)
	if errors.Is(err, sdk.ErrUnsupported) || errors.Is(err, sdk.ErrUnavailable) {
		return nil, nil
	}
	return lease, err
}

func (store *Store) PutWriteBuffer(ctx context.Context, buffer *WriteBuffer, size uint32) (uint64, error) {
	client, ok := store.client.(sdk.NativeWriteLeaseClient)
	if !ok || buffer == nil {
		return 0, syscall.EINVAL
	}
	ref, err := client.PutChunkLease(ctx, store.poolID, buffer.lease, size)
	return store.putResult(ref, err)
}

func (store *Store) putResult(ref sdk.NativeChunkRef, err error) (uint64, error) {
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

func (store *Store) BorrowRead(ctx context.Context, id uint64, off, size uint32) ([]byte, func(), error) {
	client, ok := store.client.(sdk.NativeLeaseClient)
	if !ok || size < 1<<20 || !store.borrowed.CompareAndSwap(false, true) {
		return nil, nil, nil
	}
	lease, err := client.ReadLease(ctx, store.ref(id), off, size)
	if lease != nil {
		defer lease.Close()
	}
	if err != nil {
		store.borrowed.Store(false)
		if errors.Is(err, sdk.ErrUnavailable) {
			return nil, nil, nil
		}
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, nil, err
	}
	transfer, ok := lease.(sdk.TransferableReadLease)
	if !ok {
		store.borrowed.Store(false)
		return nil, nil, nil
	}
	data, release, err := transfer.TakeBytes()
	if err != nil {
		store.borrowed.Store(false)
		return nil, nil, err
	}
	if len(data) != int(size) {
		release()
		store.borrowed.Store(false)
		return nil, nil, io.ErrUnexpectedEOF
	}
	return data[:len(data):len(data)], sync.OnceFunc(func() {
		release()
		store.borrowed.Store(false)
	}), nil
}

func (store *Store) Delete(ctx context.Context, id uint64) error {
	return store.client.DeleteChunk(ctx, store.ref(id))
}
