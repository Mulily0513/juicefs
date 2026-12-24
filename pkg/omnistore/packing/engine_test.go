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

package packing

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func engineFile(id uint64, size uint32, data string) File {
	return File{ID: id, Size: size, Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(data)), nil
	}}
}

type testPayloadBuffer struct {
	data   []byte
	closed int
}

func (buffer *testPayloadBuffer) Capacity() uint32 { return uint32(len(buffer.data)) }
func (buffer *testPayloadBuffer) Close()           { buffer.closed++ }
func (buffer *testPayloadBuffer) WithWritableBytes(fill func([]byte) error) error {
	return fill(buffer.data)
}

func TestEngineFillsAndReleasesAllocatedPayload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	buffer := &testPayloadBuffer{data: make([]byte, 8)}
	engine, err := NewEngine(ctx, EngineConfig{ChunkSize: 8, MaxWindowFiles: 4, Allocate: func(_ context.Context, size uint32) (PayloadBuffer, error) {
		if size != buffer.Capacity() {
			return nil, io.ErrShortBuffer
		}
		return buffer, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range []File{engineFile(90, 3, "xyz"), engineFile(14, 5, "abcde")} {
		if err := engine.Submit(ctx, file); err != nil {
			t.Fatal(err)
		}
	}
	flushed := make(chan error, 1)
	go func() { flushed <- engine.Flush(ctx) }()
	select {
	case result := <-engine.Results():
		if result.Err != nil || result.Chunk == nil {
			t.Fatalf("unexpected result: %+v", result)
		}
		packed := result.Chunk
		if packed.Buffer != buffer || packed.Data != nil || string(buffer.data) != "abcdexyz" {
			t.Errorf("packed data was not produced in the allocated buffer: %q", buffer.data)
		}
		packed.Release()
		packed.Release()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil || buffer.closed != 1 {
		t.Fatalf("close=%v buffer released %d times", err, buffer.closed)
	}
}

func TestEngineFlushAndLayout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	engine, err := NewEngine(ctx, EngineConfig{ChunkSize: 8, MaxWindowFiles: 8})
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range []File{engineFile(90, 3, "xyz"), engineFile(14, 5, "abcde")} {
		if err := engine.Submit(ctx, file); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Submit(ctx, engineFile(90, 3, "xyz")); err == nil {
		t.Fatal("accepted duplicate ID in the collecting window")
	}
	flushed := make(chan error, 1)
	go func() { flushed <- engine.Flush(ctx) }()
	select {
	case result := <-engine.Results():
		if result.Err != nil || result.Chunk == nil {
			t.Fatalf("unexpected result: %+v", result)
		}
		chunk := result.Chunk
		if string(chunk.Data) != "abcdexyz" || len(chunk.Files) != 2 || chunk.Files[0] != (PackedEntry{14, 0, 5}) || chunk.Files[1] != (PackedEntry{90, 5, 3}) {
			t.Errorf("unexpected chunk layout %q: %+v", chunk.Data, chunk.Files)
		}
		chunk.Release()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	if err := engine.Submit(ctx, engineFile(3, 5, "later")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("submit after close: %v", err)
	}
}

func TestEngineBackpressureAndBufferOwnership(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	engine, err := NewEngine(ctx, EngineConfig{ChunkSize: 8, MaxWindowFiles: 100, MaxMemoryBytes: 520})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Submit(ctx, engineFile(1, 5, "first")); err != nil {
		t.Fatal(err)
	}
	var first *PackedChunk
	select {
	case result := <-engine.Results():
		first = result.Chunk
	case <-ctx.Done():
		t.Fatal("descriptor budget did not seal the window")
	}
	if first == nil {
		t.Fatal("no chunk produced")
	}
	defer first.Release()
	for _, file := range []File{engineFile(2, 6, "second"), engineFile(3, 5, "third")} {
		if err := engine.Submit(ctx, file); err != nil {
			t.Fatal(err)
		}
	}
	submitCtx, stop := context.WithTimeout(ctx, 40*time.Millisecond)
	defer stop()
	if err := engine.Submit(submitCtx, engineFile(4, 6, "fourth")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fourth submit should block: %v", err)
	}
	if string(first.Data) != "first" {
		t.Fatal("payload reused before release")
	}
	first.Release()
	closed := make(chan error, 1)
	go func() { closed <- engine.Close() }()
	for _, want := range []string{"second", "third"} {
		select {
		case result := <-engine.Results():
			if result.Chunk == nil || string(result.Chunk.Data) != want {
				t.Fatalf("wanted %q, got %+v", want, result)
			}
			result.Chunk.Release()
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

func TestEngineReadFailureIsolation(t *testing.T) {
	for _, data := range []string{"abc", "abcde"} {
		t.Run(data, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			engine, err := NewEngine(ctx, EngineConfig{ChunkSize: 8})
			if err != nil {
				t.Fatal(err)
			}
			for _, file := range []File{engineFile(1, 4, data), engineFile(2, 4, "wxyz"), engineFile(3, 4, "klmn")} {
				if err := engine.Submit(ctx, file); err != nil {
					t.Fatal(err)
				}
			}
			closed := make(chan error, 1)
			go func() { closed <- engine.Close() }()
			for _, id := range []uint64{1, 2} {
				select {
				case result := <-engine.Results():
					if result.FileID != id || result.Err == nil || result.Chunk != nil {
						t.Fatalf("expected failure for %d, got %+v", id, result)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			select {
			case result := <-engine.Results():
				if result.Chunk == nil || string(result.Chunk.Data) != "klmn" {
					t.Fatalf("unrelated chunk did not succeed: %+v", result)
				}
				result.Chunk.Release()
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEngineCancellationDrainsAcceptedFiles(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	engine, err := NewEngine(ctx, EngineConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Submit(ctx, engineFile(12, 4, "data")); err != nil {
		t.Fatal(err)
	}
	cancel()
	closed := make(chan error, 1)
	go func() { closed <- engine.Close() }()
	select {
	case result := <-engine.Results():
		if result.FileID != 12 || !errors.Is(result.Err, context.Canceled) {
			t.Fatalf("accepted file did not receive cancellation: %+v", result)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no cancellation result")
	}
	if err := <-closed; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
