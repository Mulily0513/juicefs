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
	"time"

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
	LeaseEligible
	payloadStages
)

type Store struct {
	client       sdk.NativeClient
	pageClient   sdk.NativePageLeaseClient
	poolID       uint64
	borrowBudget int32
	borrowed     atomic.Int32
	borrowPages  atomic.Int32
	borrowPeak   atomic.Int32
	borrowHold   prometheus.Observer
	payload      [payloadStages]prometheus.Counter
	fallbacks    [fallbackReasons]struct{ count, bytes prometheus.Counter }
}

type FallbackReason int

const (
	BorrowBudget FallbackReason = iota
	LeaseUnsupported
	LeaseUnavailable
	NonNativeReply
	NativePoolExhausted
	SmallRange
	PhysicalBoundary
	LogicalBoundary
	CacheHit
	CacheFill
	PendingRead
	CompactionRead
	SmallWrite
	WriteBuilderUnavailable
	TCPReply
	RDMANonSplitReply
	SliceSubrange
	fallbackReasons
)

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
	for index, stage := range [payloadStages]string{"ingress_copy", "page_copy", "cache_admission_copy", "borrowed_page", "packing_lease", "packing_buffer_fallback", "lease_eligible"} {
		store.payload[index] = counters.WithLabelValues(stage)
	}
	counts := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "omnistore_juicefs_payload_fallback_total", Help: "Payload path decisions by reason."}, []string{"reason"})
	bytes := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "omnistore_juicefs_payload_fallback_bytes_total", Help: "Logical bytes affected by payload path decisions."}, []string{"reason"})
	hold := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "omnistore_juicefs_borrowed_page_hold_seconds", Help: "Time from receiving a Native page to releasing its final reference.", Buckets: prometheus.ExponentialBuckets(0.0001, 4, 10)})
	for _, collector := range []prometheus.Collector{counts, bytes, hold,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "omnistore_juicefs_borrowed_page_budget", Help: "Maximum outstanding Native page admissions."}, func() float64 { return float64(store.borrowBudget) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "omnistore_juicefs_borrowed_pages_outstanding", Help: "Current Native pages handed to readers."}, func() float64 { return float64(store.borrowPages.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "omnistore_juicefs_borrowed_pages_peak", Help: "Peak Native pages handed to readers."}, func() float64 { return float64(store.borrowPeak.Load()) }),
	} {
		if err := reg.Register(collector); err != nil {
			return err
		}
	}
	for index, reason := range [fallbackReasons]string{"borrow_budget", "lease_unsupported", "lease_unavailable", "non_native_reply", "native_pool_exhausted", "small_range", "physical_boundary", "logical_boundary", "cache_hit", "cache_fill", "pending", "compaction", "small_write", "write_builder_unavailable", "tcp_reply", "rdma_non_split_reply", "slice_subrange"} {
		store.fallbacks[index].count = counts.WithLabelValues(reason)
		store.fallbacks[index].bytes = bytes.WithLabelValues(reason)
	}
	store.borrowHold = hold
	return nil
}

func (store *Store) ObserveFallback(reason FallbackReason, size int) {
	if metrics := store.fallbacks[reason]; metrics.count != nil && size > 0 {
		metrics.count.Inc()
		metrics.bytes.Add(float64(size))
	}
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
	store := &Store{client: client, poolID: poolID}
	if pages, ok := client.(sdk.NativePageLeaseClient); ok {
		store.pageClient = pages
		store.borrowBudget = int32(pages.SharedReadLeaseSlots() / 2)
	}
	return store, nil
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
	builder, ok := store.client.(sdk.NativeWriteBuilderClient)
	if !ok {
		return nil, nil
	}
	lease, err := builder.AcquireWriteBuilder(ctx, size)
	if errors.Is(err, sdk.ErrUnsupported) || errors.Is(err, sdk.ErrUnavailable) {
		store.ObserveFallback(WriteBuilderUnavailable, int(size))
		return nil, nil
	}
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
	if size < 1<<20 {
		store.ObserveFallback(SmallRange, int(size))
		return nil, nil, nil
	}
	if store.pageClient == nil || store.borrowBudget == 0 {
		store.ObserveFallback(LeaseUnsupported, int(size))
		return nil, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	store.ObservePayload(LeaseEligible, int(size))
	for active := store.borrowed.Load(); ; active = store.borrowed.Load() {
		if active >= store.borrowBudget {
			store.ObserveFallback(BorrowBudget, int(size))
			return nil, nil, nil
		}
		if store.borrowed.CompareAndSwap(active, active+1) {
			break
		}
	}
	handedOff := false
	defer func() {
		if !handedOff {
			store.borrowed.Add(-1)
		}
	}()
	lease, err := store.pageClient.ReadPageLease(ctx, store.ref(id), off, size)
	if lease != nil {
		defer lease.Close()
	}
	if err != nil {
		if errors.Is(err, sdk.ErrUnavailable) {
			store.ObserveFallback(LeaseUnavailable, int(size))
			return nil, nil, nil
		}
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, nil, err
	}
	if lease == nil {
		return nil, nil, io.ErrUnexpectedEOF
	}
	native := lease.NativeBacked()
	data, release, err := lease.TakeBytes()
	if err != nil {
		return nil, nil, err
	}
	if len(data) != int(size) {
		release()
		return nil, nil, io.ErrUnexpectedEOF
	}
	if !native {
		release()
		reason := NonNativeReply
		if lease.NativeSlotUnavailable() {
			reason = NativePoolExhausted
		} else {
			switch sdk.PageReadReplyTransport(lease) {
			case "tcp":
				reason = TCPReply
			case "rdma":
				reason = RDMANonSplitReply
			}
		}
		store.ObserveFallback(reason, len(data))
		return data[:len(data):len(data)], nil, nil
	}
	handedOff = true
	active := store.borrowPages.Add(1)
	for peak := store.borrowPeak.Load(); peak < active; peak = store.borrowPeak.Load() {
		if store.borrowPeak.CompareAndSwap(peak, active) {
			break
		}
	}
	var started time.Time
	if store.borrowHold != nil {
		started = time.Now()
	}
	return data[:len(data):len(data)], sync.OnceFunc(func() {
		release()
		store.borrowPages.Add(-1)
		store.borrowed.Add(-1)
		if store.borrowHold != nil {
			store.borrowHold.Observe(time.Since(started).Seconds())
		}
	}), nil
}

func (store *Store) Delete(ctx context.Context, id uint64) error {
	return store.client.DeleteChunk(ctx, store.ref(id))
}
