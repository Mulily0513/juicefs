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

package bulk

import (
	"context"
	"errors"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"io"
	"sync"
)

type packingTask[T any] struct {
	object T
	finish func(error)
}

type Packer[T any] struct {
	open    func(context.Context, T) (io.ReadCloser, error)
	publish func(context.Context, *packing.PackedChunk, []T) []error
	engine  *packing.Engine
	mu      sync.Mutex
	nextID  uint64
	tasks   map[uint64]packingTask[T]
	done    chan struct{}
}

func New[T any](open func(context.Context, T) (io.ReadCloser, error), publish func(context.Context, *packing.PackedChunk, []T) []error, allocate packing.PayloadAllocator) (*Packer[T], error) {
	engine, err := packing.NewEngine(context.Background(), packing.EngineConfig{Allocate: allocate})
	if err != nil {
		return nil, err
	}
	bulk := &Packer[T]{open: open, publish: publish, engine: engine, tasks: make(map[uint64]packingTask[T]), done: make(chan struct{})}
	go bulk.consume()
	return bulk, nil
}

func (bulk *Packer[T]) Submit(obj T, size uint32, finish func(error)) {
	bulk.mu.Lock()
	bulk.nextID++
	id := bulk.nextID
	bulk.tasks[id] = packingTask[T]{object: obj, finish: finish}
	bulk.mu.Unlock()
	if err := bulk.engine.Submit(context.Background(), packing.File{ID: id, Size: size, Open: func(ctx context.Context) (io.ReadCloser, error) {
		return bulk.open(ctx, obj)
	}}); err != nil {
		bulk.take(id).finish(err)
	}
}

func (bulk *Packer[T]) take(id uint64) packingTask[T] {
	bulk.mu.Lock()
	defer bulk.mu.Unlock()
	task := bulk.tasks[id]
	delete(bulk.tasks, id)
	return task
}

func (bulk *Packer[T]) consume() {
	defer close(bulk.done)
	for result := range bulk.engine.Results() {
		if result.Err != nil {
			bulk.take(result.FileID).finish(result.Err)
			continue
		}
		chunk := result.Chunk
		tasks := make([]packingTask[T], len(chunk.Files))
		objects := make([]T, len(tasks))
		for index, entry := range chunk.Files {
			tasks[index] = bulk.take(entry.FileID)
			objects[index] = tasks[index].object
		}
		outcomes := bulk.publish(context.Background(), chunk, objects)
		chunk.Release()
		for index, task := range tasks {
			if len(outcomes) == len(tasks) {
				task.finish(outcomes[index])
			} else {
				task.finish(errors.New("incomplete packed publication results"))
			}
		}
	}
}

func (bulk *Packer[T]) Close() error {
	if bulk == nil {
		return nil
	}
	err := bulk.engine.Close()
	<-bulk.done
	return err
}

func Publish[C context.Context, T any](caller C, writer *storage.PackedChunkWriter[C], packed *packing.PackedChunk, files []T, skipped error, publish func(C, T, storage.PackedSlice, packing.PackedEntry) error) []error {
	result := make([]error, len(files))
	ref, entries, err := writer.Write(caller, packed)
	if err != nil {
		for index := range result {
			result[index] = err
		}
		return result
	}
	for index, file := range files {
		result[index] = publish(caller, file, ref, entries[index])
	}
	if err := writer.Close(caller, ref.Id); err != nil {
		for index := range result {
			if errors.Is(result[index], skipped) {
				result[index] = nil
			}
			result[index] = errors.Join(err, result[index])
		}
	}
	return result
}
