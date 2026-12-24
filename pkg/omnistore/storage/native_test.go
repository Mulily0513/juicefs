package storage

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	sdk "omnistorage/sdk/go"
)

type borrowSDK struct {
	sdk.NativeClient
	releases atomic.Int32
	shared   int
	fallback bool
}

type borrowLease struct {
	sdk.ChunkReadLease
	data    []byte
	release func()
	native  bool
}

func (lease borrowLease) Close() {}

func (lease borrowLease) NativeBacked() bool { return lease.native }

func (lease borrowLease) NativeSlotUnavailable() bool { return false }

func (lease borrowLease) TakeBytes() ([]byte, func(), error) {
	return lease.data, lease.release, nil
}

func (client *borrowSDK) SharedReadLeaseSlots() int { return client.shared }

func (client *borrowSDK) ReadPageLease(_ context.Context, _ sdk.NativeChunkRef, _, size uint32) (sdk.PageReadLease, error) {
	return borrowLease{data: make([]byte, size, size+1), native: !client.fallback, release: func() { client.releases.Add(1) }}, nil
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
