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
	"strings"
	"testing"
	"time"

	uploadjournal "github.com/juicedata/juicefs/pkg/omnistore/journal"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/stretchr/testify/require"
	omnistore "omnistorage/sdk/go"
)

type packedWriterJournal struct {
	events      *[]string
	registerErr error
	adoptErr    error
	adopted     uploadjournal.PackingAttempt
	cleanupErr  error
}

func (journal *packedWriterJournal) BeginPackingUpload(context.Context, uint32) (uint64, error) {
	*journal.events = append(*journal.events, "begin")
	return 17, nil
}

func (journal *packedWriterJournal) RegisterPackingAttempt(_ context.Context, _ uint64, _ uploadjournal.PackingAttempt) error {
	*journal.events = append(*journal.events, "register")
	return journal.registerErr
}

func (journal *packedWriterJournal) AdoptPackingAttempt(_ context.Context, _ uint64, attempt uploadjournal.PackingAttempt) error {
	*journal.events = append(*journal.events, "adopt")
	journal.adopted = attempt
	return journal.adoptErr
}

func (journal *packedWriterJournal) ClosePackingUpload(ctx context.Context, _ uint64) error {
	*journal.events = append(*journal.events, "close")
	journal.cleanupErr = ctx.Err()
	return journal.cleanupErr
}

type packedWriterSDK struct {
	omnistore.NativeIntentClient
	put func(context.Context, uint64, []byte, func(context.Context, omnistore.NativeWriteAttempt) error) (omnistore.NativeChunkRef, error)
}

func (client packedWriterSDK) PutChunkWithIntent(ctx context.Context, poolID uint64, data []byte, register func(context.Context, omnistore.NativeWriteAttempt) error) (omnistore.NativeChunkRef, error) {
	return client.put(ctx, poolID, data, register)
}

func TestPackedChunkWriter(t *testing.T) {
	failed := errors.New("injected failure")
	for _, test := range []struct {
		name                          string
		registerErr, putErr, adoptErr error
		want                          []string
	}{
		{name: "register each attempt before writing, adopt only selected", want: []string{"begin", "register", "put", "register", "put", "adopt", "close"}},
		{name: "registration failure", registerErr: failed, want: []string{"begin", "register", "close"}},
		{name: "failed PUT", putErr: failed, want: []string{"begin", "register", "put", "close"}},
		{name: "failed adoption", adoptErr: failed, want: []string{"begin", "register", "put", "register", "put", "adopt", "close"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			engine, err := packing.NewEngine(ctx, packing.EngineConfig{ChunkSize: 8, MaxWindowFiles: 1})
			require.NoError(t, err)
			require.NoError(t, engine.Submit(ctx, packing.File{ID: 8, Size: 4, Open: func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("data")), nil
			}}))
			var packed *packing.PackedChunk
			select {
			case result := <-engine.Results():
				packed = result.Chunk
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.NotNil(t, packed)
			defer packed.Release()
			var events []string
			journal := &packedWriterJournal{events: &events, registerErr: test.registerErr, adoptErr: test.adoptErr}
			writer := &PackedChunkWriter[context.Context]{rebind: func(ctx context.Context, _ context.Context) context.Context { return ctx }, journal: journal, poolID: 7, client: packedWriterSDK{put: func(putCtx context.Context, pool uint64, data []byte, register func(context.Context, omnistore.NativeWriteAttempt) error) (omnistore.NativeChunkRef, error) {
				attempt := omnistore.NativeWriteAttempt{Ref: omnistore.NativeChunkRef{PoolID: pool, ChunkID: 501}, PGID: 2, Epoch: 1, OSDIDs: [3]int32{1, 2, 3}}
				require.Equal(t, "data", string(data))
				if err := register(putCtx, attempt); err != nil {
					return omnistore.NativeChunkRef{}, err
				}
				events = append(events, "put")
				if test.putErr != nil {
					cancel()
					return omnistore.NativeChunkRef{}, test.putErr
				}
				attempt.Ref.ChunkID++
				if err := register(putCtx, attempt); err != nil {
					return omnistore.NativeChunkRef{}, err
				}
				events = append(events, "put")
				return attempt.Ref, nil
			}}}
			ref, layout, err := writer.Write(ctx, packed)
			if test.registerErr != nil || test.putErr != nil || test.adoptErr != nil {
				require.ErrorIs(t, err, failed)
				require.Zero(t, ref.Id)
				require.Empty(t, layout)
			} else {
				require.NoError(t, err)
				require.Equal(t, PackedSlice{Id: 17, Size: 4}, ref)
				require.Equal(t, []packing.PackedEntry{{FileID: 8, Length: 4}}, layout)
				require.EqualValues(t, 502, journal.adopted.ChunkID)
				require.Equal(t, "adopt", events[len(events)-1], "caller still owns the pin")
				require.NoError(t, writer.Close(ctx, ref.Id))
			}
			require.NoError(t, journal.cleanupErr)
			require.Empty(t, packed.Data)
			require.Equal(t, test.want, events)
			closed := make(chan error, 1)
			go func() { closed <- engine.Close() }()
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("writer did not return leased buffer")
			}
		})
	}
}

type packedWriteLease struct {
	data   []byte
	closed int
}

func (lease *packedWriteLease) Capacity() uint32 { return uint32(len(lease.data)) }
func (lease *packedWriteLease) Close()           { lease.closed++ }
func (lease *packedWriteLease) WithWritableBytes(fill func([]byte) error) error {
	return fill(lease.data)
}

type packedLeaseSDK struct {
	omnistore.NativeWriteLeaseClient
	lease *packedWriteLease
	put   func()
}

func (client packedLeaseSDK) AcquireWriteBuffer(_ context.Context, size uint32) (omnistore.ChunkWriteLease, error) {
	client.lease.data = make([]byte, size)
	return client.lease, nil
}

func (client packedLeaseSDK) PutChunkLeaseWithIntent(ctx context.Context, poolID uint64, lease omnistore.ChunkWriteLease, length uint32, register func(context.Context, omnistore.NativeWriteAttempt) error) (omnistore.NativeChunkRef, error) {
	if lease != client.lease || length != uint32(len(client.lease.data)) || string(client.lease.data) != "data" {
		return omnistore.NativeChunkRef{}, omnistore.ErrInvalidArgument
	}
	attempt := omnistore.NativeWriteAttempt{Ref: omnistore.NativeChunkRef{PoolID: poolID, ChunkID: 501}, PGID: 2, Epoch: 1, OSDIDs: [3]int32{1, 2, 3}}
	if err := register(ctx, attempt); err != nil {
		return omnistore.NativeChunkRef{}, err
	}
	client.put()
	return attempt.Ref, nil
}

func TestPackedWriterUsesSameLeaseAndJournal(t *testing.T) {
	ctx := context.Background()
	var events []string
	lease := &packedWriteLease{}
	client := packedLeaseSDK{lease: lease, put: func() { events = append(events, "leased put") }}
	store, err := New(client, 7)
	require.NoError(t, err)
	journal := &packedWriterJournal{events: &events}
	writer, err := NewPackedChunkWriter(store, journal, int(packing.ChunkCapacity), func(ctx context.Context, _ context.Context) context.Context { return ctx })
	require.NoError(t, err)
	buffer, err := writer.Allocate(ctx, 4)
	require.NoError(t, err)
	require.NoError(t, buffer.WithWritableBytes(func(data []byte) error { copy(data, "data"); return nil }))
	packed := &packing.PackedChunk{Buffer: buffer, Files: []packing.PackedEntry{{FileID: 8, Length: 4}}}
	ref, layout, err := writer.Write(ctx, packed)
	require.NoError(t, err)
	require.Equal(t, PackedSlice{Id: 17, Size: 4}, ref)
	require.Equal(t, []packing.PackedEntry{{FileID: 8, Length: 4}}, layout)
	require.EqualValues(t, 501, journal.adopted.ChunkID)
	require.NoError(t, writer.Close(ctx, ref.Id))
	require.Equal(t, []string{"begin", "register", "leased put", "adopt", "close"}, events)
	require.Equal(t, 1, lease.closed)
}
