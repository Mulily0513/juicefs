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
	"fmt"
	"io"
)

type EngineConfig struct {
	ChunkSize      uint32
	MaxWindowFiles int
	MaxWindowBytes uint64
	MaxMemoryBytes uint64
	Allocate       PayloadAllocator
}

type PayloadBuffer interface {
	Capacity() uint32
	WithWritableBytes(func([]byte) error) error
	Close()
}

type PayloadAllocator func(context.Context, uint32) (PayloadBuffer, error)

type File struct {
	ID   uint64
	Size uint32
	Open func(context.Context) (io.ReadCloser, error)
}

type PackedChunk struct {
	Data    []byte
	Buffer  PayloadBuffer
	Files   []PackedEntry
	release func()
}

func (chunk *PackedChunk) Size() uint32 {
	if chunk.Buffer != nil {
		return chunk.Buffer.Capacity()
	}
	return uint32(len(chunk.Data))
}

func (chunk *PackedChunk) Release() {
	if chunk.Buffer != nil {
		chunk.Buffer.Close()
		chunk.Buffer = nil
	}
	if chunk.release != nil {
		release := chunk.release
		chunk.Data, chunk.Files, chunk.release = nil, nil, nil
		release()
	}
}

type Result struct {
	Chunk  *PackedChunk
	FileID uint64
	Err    error
}

type engineWindow struct {
	files []File
	ids   map[uint64]struct{}
	size  uint64
	done  chan struct{}
}

type Engine struct {
	config  EngineConfig
	ctx     context.Context
	gate    chan struct{}
	slots   chan struct{}
	windows chan *engineWindow
	results chan Result
	done    chan struct{}
	current *engineWindow
	last    <-chan struct{}
	closed  bool
}

func NewEngine(ctx context.Context, config EngineConfig) (*Engine, error) {
	if config.ChunkSize == 0 {
		config.ChunkSize = ChunkCapacity
	}
	if config.MaxWindowFiles == 0 {
		config.MaxWindowFiles = 16384
	}
	if config.MaxWindowBytes == 0 {
		config.MaxWindowBytes = 4 << 30
	}
	if config.MaxMemoryBytes == 0 {
		config.MaxMemoryBytes = 64 << 20
	}
	if config.ChunkSize < 2 || config.ChunkSize > ChunkCapacity || config.MaxWindowFiles < 1 || uint64(config.MaxWindowFiles) > 1<<31-1 || config.MaxMemoryBytes < uint64(config.ChunkSize)+512 {
		return nil, errors.New("invalid packing engine limits")
	}
	config.MaxWindowFiles = int(min(uint64(config.MaxWindowFiles), (config.MaxMemoryBytes-uint64(config.ChunkSize))/512))
	engine := &Engine{config: config, ctx: ctx, gate: make(chan struct{}, 1), slots: make(chan struct{}, 2), windows: make(chan *engineWindow, 2), results: make(chan Result), done: make(chan struct{})}
	go engine.run()
	return engine, nil
}

func (engine *Engine) Results() <-chan Result { return engine.results }

func (engine *Engine) Submit(ctx context.Context, file File) error {
	if file.Open == nil || file.Size == 0 || file.Size >= engine.config.ChunkSize || uint64(file.Size) > engine.config.MaxWindowBytes {
		return fmt.Errorf("invalid packing file %d (size %d)", file.ID, file.Size)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-engine.ctx.Done():
		return engine.ctx.Err()
	case engine.gate <- struct{}{}:
	}
	defer func() { <-engine.gate }()
	if engine.closed {
		return io.ErrClosedPipe
	}
	if err := engine.ctx.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if engine.current != nil && engine.current.size+uint64(file.Size) > engine.config.MaxWindowBytes {
		engine.seal()
	}
	if engine.current == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-engine.ctx.Done():
			return engine.ctx.Err()
		case engine.slots <- struct{}{}:
		}
		engine.current = &engineWindow{files: make([]File, 0, engine.config.MaxWindowFiles), ids: make(map[uint64]struct{}), done: make(chan struct{})}
	}
	window := engine.current
	if _, exists := window.ids[file.ID]; exists {
		return fmt.Errorf("duplicate packing file %d in window", file.ID)
	}
	window.ids[file.ID] = struct{}{}
	window.files = append(window.files, file)
	window.size += uint64(file.Size)
	if len(window.files) == engine.config.MaxWindowFiles || window.size == engine.config.MaxWindowBytes {
		engine.seal()
	}
	return nil
}

func (engine *Engine) seal() {
	if engine.current != nil {
		window := engine.current
		window.ids = nil
		engine.windows <- window
		engine.last = window.done
		engine.current = nil
	}
}

func (engine *Engine) Flush(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case engine.gate <- struct{}{}:
	}
	engine.seal()
	last := engine.last
	<-engine.gate
	if last != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-last:
		}
	}
	return engine.ctx.Err()
}

func (engine *Engine) Close() error {
	engine.gate <- struct{}{}
	if !engine.closed {
		engine.closed = true
		engine.seal()
		close(engine.windows)
	}
	<-engine.gate
	<-engine.done
	return engine.ctx.Err()
}

func (engine *Engine) run() {
	defer close(engine.done)
	defer close(engine.results)
	var payload []byte
	layout := make([]PackedEntry, engine.config.MaxWindowFiles)
	available := make(chan struct{}, 1)
	available <- struct{}{}
	for window := range engine.windows {
		engine.build(window.files, &payload, layout, available)
		close(window.done)
		<-engine.slots
	}
	<-available
}

func (engine *Engine) build(files []File, payload *[]byte, layout []PackedEntry, available chan struct{}) {
	fail := func(entries []PackedEntry, err error) {
		for _, entry := range entries {
			engine.results <- Result{FileID: files[entry.FileID].ID, Err: err}
		}
	}
	descriptors := make([]FileDescriptor, len(files))
	for index, file := range files {
		descriptors[index] = FileDescriptor{ID: uint64(index), Size: file.Size}
	}
	plan, _, err := Pack(descriptors, Config{Algorithm: FFD, Capacity: engine.config.ChunkSize})
	if err != nil {
		for _, file := range files {
			engine.results <- Result{FileID: file.ID, Err: err}
		}
		return
	}
	for _, chunk := range plan.Chunks {
		entries := plan.Entries[chunk.Start:chunk.End]
		select {
		case <-engine.ctx.Done():
			fail(entries, engine.ctx.Err())
			continue
		case <-available:
		}
		fill := func(data []byte) error {
			if len(data) < int(chunk.UsedBytes) {
				return io.ErrShortBuffer
			}
			for index, entry := range entries {
				file := files[entry.FileID]
				if err := readPackingFile(engine.ctx, file, data[entry.Offset:entry.Offset+entry.Length]); err != nil {
					return fmt.Errorf("read packing file %d: %w", file.ID, err)
				}
				layout[index] = PackedEntry{FileID: file.ID, Offset: entry.Offset, Length: entry.Length}
			}
			return nil
		}
		packed := &PackedChunk{Files: layout[:len(entries):len(entries)], release: func() { available <- struct{}{} }}
		var err error
		if engine.config.Allocate != nil {
			packed.Buffer, err = engine.config.Allocate(engine.ctx, chunk.UsedBytes)
		}
		if err == nil && packed.Buffer != nil {
			if packed.Buffer.Capacity() != chunk.UsedBytes {
				err = io.ErrShortBuffer
			} else {
				err = packed.Buffer.WithWritableBytes(fill)
			}
		} else if err == nil {
			if *payload == nil {
				*payload = make([]byte, engine.config.ChunkSize)
			}
			packed.Data = (*payload)[:chunk.UsedBytes:chunk.UsedBytes]
			err = fill(packed.Data)
		}
		if err != nil {
			packed.Release()
			fail(entries, err)
			continue
		}
		engine.results <- Result{Chunk: packed}
	}
}

func readPackingFile(ctx context.Context, file File, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	reader, err := file.Open(ctx)
	if err != nil {
		return err
	}
	if reader == nil {
		return errors.New("packing source returned a nil reader")
	}
	_, err = io.ReadFull(reader, data)
	if err == nil {
		var extra [1]byte
		if _, end := io.ReadFull(reader, extra[:]); end != io.EOF {
			if end == nil {
				end = errors.New("file is longer than its descriptor")
			}
			err = end
		}
	}
	return errors.Join(err, reader.Close(), ctx.Err())
}
