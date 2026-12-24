package storage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	sdk "omnistorage/sdk/go"
)

type borrowSDK struct {
	sdk.NativeClient
	releases int
}

type borrowLease struct {
	sdk.ChunkReadLease
	data    []byte
	release func()
}

func (lease borrowLease) Close() {}

func (lease borrowLease) TakeBytes() ([]byte, func(), error) {
	return lease.data, lease.release, nil
}

func (client *borrowSDK) ReadLease(_ context.Context, _ sdk.NativeChunkRef, _, size uint32) (sdk.ChunkReadLease, error) {
	return borrowLease{data: make([]byte, size, size+1), release: func() { client.releases++ }}, nil
}

func TestBorrowReadReleaseDoesNotClearNewBorrower(t *testing.T) {
	client := &borrowSDK{}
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
	require.Equal(t, 1, client.releases)
	releaseSecond()
	require.Equal(t, 2, client.releases)
}
