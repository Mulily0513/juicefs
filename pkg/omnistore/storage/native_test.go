package storage

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	sdk "omnistorage/sdk/go"
)

type borrowSDK struct {
	sdk.NativeClient
	releases  atomic.Int32
	shared    int
	fallback  bool
	transport string
	exhausted bool
	started   chan struct{}
}

type borrowLease struct {
	sdk.ChunkReadLease
	data      []byte
	release   func()
	native    bool
	transport string
	exhausted bool
}

func (lease borrowLease) Close() {}

func (lease borrowLease) NativeBacked() bool { return lease.native }

func (lease borrowLease) NativeSlotUnavailable() bool { return lease.exhausted }

func (lease borrowLease) ReplyTransport() string { return lease.transport }

func (lease borrowLease) TakeBytes() ([]byte, func(), error) {
	return lease.data, lease.release, nil
}

func (client *borrowSDK) SharedReadLeaseSlots() int { return client.shared }

func (client *borrowSDK) ReadPageLease(ctx context.Context, ref sdk.NativeChunkRef, _, size uint32) (sdk.PageReadLease, error) {
	if client.started != nil && ref.ChunkID == 1 {
		close(client.started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return borrowLease{data: make([]byte, size, size+1), native: !client.fallback, transport: client.transport, exhausted: client.exhausted, release: func() { client.releases.Add(1) }}, nil
}

func TestBorrowReadFallbackReplyMetrics(t *testing.T) {
	for _, test := range []struct {
		transport string
		exhausted bool
		reason    FallbackReason
	}{
		{"", false, NonNativeReply},
		{"tcp", false, TCPReply},
		{"rdma", false, RDMANonSplitReply},
		{"rdma", true, NativePoolExhausted},
	} {
		store, err := New(&borrowSDK{shared: 2, fallback: true, transport: test.transport, exhausted: test.exhausted}, 1)
		require.NoError(t, err)
		require.NoError(t, store.RegisterMetrics(prometheus.NewRegistry()))
		const size = 1 << 20
		data, release, err := store.BorrowRead(context.Background(), 1, 0, size)
		require.NoError(t, err)
		require.Len(t, data, size)
		require.Nil(t, release)
		for _, reason := range []FallbackReason{NonNativeReply, TCPReply, RDMANonSplitReply, NativePoolExhausted} {
			var expected float64
			if reason == test.reason {
				expected = 1
			}
			require.Equal(t, expected, testutil.ToFloat64(store.fallbacks[reason].count))
			require.Equal(t, expected*size, testutil.ToFloat64(store.fallbacks[reason].bytes))
		}
	}
}

func TestBorrowReadReleaseDoesNotClearNewBorrower(t *testing.T) {
	client := &borrowSDK{shared: 2}
	store, err := New(client, 1)
	require.NoError(t, err)
	ctx := context.Background()
	data, releaseFirst, err := store.BorrowRead(ctx, 1, 0, 1<<20)
	require.NoError(t, err)
	require.Equal(t, len(data), cap(data))
	releaseFirst()
	_, releaseSecond, err := store.BorrowRead(ctx, 2, 0, 1<<20)
	require.NoError(t, err)
	require.NotNil(t, releaseSecond)
	releaseFirst()
	_, releaseThird, err := store.BorrowRead(ctx, 3, 0, 1<<20)
	require.NoError(t, err)
	require.Nil(t, releaseThird)
	require.EqualValues(t, 1, client.releases.Load())
	releaseSecond()
	require.EqualValues(t, 2, client.releases.Load())
}

func TestBorrowReadCancelRestoresInFlightBudget(t *testing.T) {
	const size = 1 << 20
	client := &borrowSDK{shared: 2, started: make(chan struct{})}
	store, err := New(client, 1)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, release, err := store.BorrowRead(ctx, 1, 0, size)
		if release != nil {
			release()
		}
		done <- err
	}()
	select {
	case <-client.started:
	case <-ctx.Done():
		t.Fatal("read did not reach SDK")
	}
	data, release, err := store.BorrowRead(ctx, 2, 0, size)
	require.NoError(t, err)
	require.Nil(t, data)
	require.Nil(t, release)
	require.EqualValues(t, 1, store.borrowed.Load())
	require.Zero(t, store.borrowPages.Load())
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Zero(t, store.borrowed.Load())
	require.Zero(t, client.releases.Load())
	data, release, err = store.BorrowRead(context.Background(), 2, 0, size)
	require.NoError(t, err)
	require.Len(t, data, size)
	require.NotNil(t, release)
	release()
	require.Zero(t, store.borrowed.Load())
	require.EqualValues(t, 1, client.releases.Load())
}

func TestBorrowReadConcurrentCapacityAndRecovery(t *testing.T) {
	for _, shared := range []int{0, 6, 14} {
		client := &borrowSDK{shared: shared}
		store, err := New(client, 1)
		require.NoError(t, err)
		ctx := context.Background()
		var workers sync.WaitGroup
		var release [16]func()
		var failures [16]error
		for index := range release {
			workers.Add(1)
			go func(index int) {
				defer workers.Done()
				_, release[index], failures[index] = store.BorrowRead(ctx, uint64(index+1), 0, 1<<20)
			}(index)
		}
		workers.Wait()
		require.EqualValues(t, shared/2, store.borrowed.Load())
		require.EqualValues(t, shared/2, store.borrowPeak.Load())
		for index, closeLease := range release {
			require.NoError(t, failures[index])
			if closeLease != nil {
				closeLease()
			}
		}
		require.EqualValues(t, shared/2, client.releases.Load())
		require.Zero(t, store.borrowed.Load())
		client.fallback = true
		if shared != 0 {
			data, closeLease, err := store.BorrowRead(ctx, 1, 0, 1<<20)
			require.NoError(t, err)
			require.Len(t, data, 1<<20)
			require.Nil(t, closeLease)
			require.Zero(t, store.borrowed.Load())
		}
	}
}
