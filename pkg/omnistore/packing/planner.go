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
	"fmt"
	"math"
	"slices"
	"time"
)

const ChunkCapacity uint32 = 4 << 20

type Algorithm string

const (
	SizePool Algorithm = "size-pool"
	FFD      Algorithm = "ffd"
	BFD      Algorithm = "bfd"
	Repacked Algorithm = "bfd-repack"
)

type FileDescriptor struct {
	ID   uint64
	Size uint32
}

type PackedEntry struct {
	FileID uint64
	Offset uint32
	Length uint32
}

type ChunkPlan struct {
	Start, End uint32
	UsedBytes  uint32
}

type Plan struct {
	Chunks  []ChunkPlan
	Entries []PackedEntry
}

type Config struct {
	Algorithm          Algorithm
	Capacity           uint32
	RepackChunks       int
	MaxRepackFiles     int
	MaxSearchNodes     uint64
	GlobalSearchBudget uint64
	MaxRepackAttempts  int
	RepackTimeLimit    time.Duration
}

type Stats struct {
	InputCheck, Copy, Sort, IndexBuild, Packing, Layout, Repacking time.Duration
	RepackAttempts, RepackSuccess, SavedChunks                     int
	SearchNodes, SearchBudgetExceeded                              uint64
}

func normalize(config Config) (Config, error) {
	if config.Capacity == 0 {
		config.Capacity = ChunkCapacity
	}
	if config.Capacity < 2 || config.Capacity > ChunkCapacity {
		return config, fmt.Errorf("chunk capacity must be in [2, %d]", ChunkCapacity)
	}
	switch config.Algorithm {
	case SizePool, FFD, BFD, Repacked:
	default:
		return config, fmt.Errorf("unknown packing algorithm %q", config.Algorithm)
	}
	if config.RepackChunks == 0 {
		config.RepackChunks = 4
	}
	if config.MaxRepackFiles == 0 {
		config.MaxRepackFiles = 32
	}
	if config.MaxSearchNodes == 0 {
		config.MaxSearchNodes = 10_000
	}
	if config.GlobalSearchBudget == 0 {
		config.GlobalSearchBudget = 200_000
	}
	if config.MaxRepackAttempts == 0 {
		config.MaxRepackAttempts = 256
	}
	if config.RepackChunks < 2 || config.RepackChunks > 8 || config.MaxRepackFiles < 2 || config.MaxRepackFiles > 64 || config.MaxRepackAttempts < 1 || config.RepackTimeLimit < 0 {
		return config, fmt.Errorf("invalid repacking limits (chunks 2–8, files 2–64, positive attempts, nonnegative time limit)")
	}
	return config, nil
}

func inspect(files []FileDescriptor, capacity uint32) (uint64, error) {
	if uint64(len(files)) > math.MaxUint32 {
		return 0, fmt.Errorf("too many files for 32-bit plan indices")
	}
	ids := make(map[uint64]struct{}, len(files))
	var total uint64
	for _, file := range files {
		if file.Size == 0 || file.Size >= capacity {
			return 0, fmt.Errorf("file %d: size %d must be in [1, %d)", file.ID, file.Size, capacity)
		}
		if _, exists := ids[file.ID]; exists {
			return 0, fmt.Errorf("duplicate file ID %d", file.ID)
		}
		ids[file.ID] = struct{}{}
		total += uint64(file.Size)
	}
	return total, nil
}

func compareFiles(left, right FileDescriptor) int {
	if left.Size > right.Size || (left.Size == right.Size && left.ID < right.ID) {
		return -1
	}
	if left != right {
		return 1
	}
	return 0
}

func Pack(files []FileDescriptor, config Config) (Plan, Stats, error) {
	var stats Stats
	config, err := normalize(config)
	if err != nil {
		return Plan{}, stats, err
	}
	started := time.Now()
	_, err = inspect(files, config.Capacity)
	stats.InputCheck = time.Since(started)
	if err != nil || len(files) == 0 {
		return Plan{}, stats, err
	}
	started = time.Now()
	ordered := slices.Clone(files)
	stats.Copy = time.Since(started)
	started = time.Now()
	slices.SortFunc(ordered, compareFiles)
	stats.Sort = time.Since(started)
	started = time.Now()
	assignments := make([]uint32, len(ordered))
	stats.IndexBuild = time.Since(started)
	var chunks int
	switch config.Algorithm {
	case SizePool:
		chunks = sizePool(ordered, config.Capacity, assignments, &stats)
	case FFD:
		chunks = firstFit(ordered, config.Capacity, assignments, &stats)
	case BFD, Repacked:
		chunks = bestFit(ordered, config.Capacity, assignments, &stats)
	}
	started = time.Now()
	plan := layout(ordered, assignments, chunks)
	stats.Layout = time.Since(started)
	if config.Algorithm == Repacked {
		started = time.Now()
		plan = repack(plan, config, &stats)
		stats.Repacking = time.Since(started)
	}
	return plan, stats, nil
}

func layout(files []FileDescriptor, assignments []uint32, chunkCount int) Plan {
	plan := Plan{Chunks: make([]ChunkPlan, chunkCount), Entries: make([]PackedEntry, len(files))}
	for _, index := range assignments {
		plan.Chunks[index].End++
	}
	var position uint32
	for index := range plan.Chunks {
		chunk := &plan.Chunks[index]
		position += chunk.End
		chunk.Start, chunk.End = position-chunk.End, position-chunk.End
	}
	for index, file := range files {
		chunk := &plan.Chunks[assignments[index]]
		plan.Entries[chunk.End] = PackedEntry{file.ID, chunk.UsedBytes, file.Size}
		chunk.End++
		chunk.UsedBytes += file.Size
	}
	return plan
}
