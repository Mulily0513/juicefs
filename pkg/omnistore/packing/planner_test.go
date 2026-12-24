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
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"
)

var algorithms = []Algorithm{SizePool, FFD, BFD, Repacked}

func descriptors(sizes ...uint32) []FileDescriptor {
	files := make([]FileDescriptor, len(sizes))
	for index, size := range sizes {
		files[index] = FileDescriptor{uint64(index), size}
	}
	return files
}

func reference(files []FileDescriptor, capacity uint32, algorithm Algorithm) Plan {
	ordered := slices.Clone(files)
	slices.SortFunc(ordered, compareFiles)
	var free []uint32
	assignments := make([]uint32, len(ordered))
	if algorithm == SizePool {
		done := make([]bool, len(ordered))
		for pending := len(ordered); pending != 0; {
			remaining := capacity
			for index, file := range ordered {
				if !done[index] && file.Size <= remaining {
					assignments[index] = uint32(len(free))
					remaining -= file.Size
					done[index] = true
					pending--
				}
			}
			free = append(free, remaining)
		}
	} else {
		for index, file := range ordered {
			chosen := -1
			for candidate, remaining := range free {
				if remaining >= file.Size && (chosen < 0 || remaining < free[chosen]) {
					chosen = candidate
					if algorithm == FFD {
						break
					}
				}
			}
			if chosen < 0 {
				chosen = len(free)
				free = append(free, capacity)
			}
			assignments[index] = uint32(chosen)
			free[chosen] -= file.Size
		}
	}
	return layout(ordered, assignments, len(free))
}

func TestAlgorithmsAgainstReference(t *testing.T) {
	random := rand.New(rand.NewSource(42))
	for trial := 0; trial < 240; trial++ {
		capacity := uint32(37 + random.Intn(250))
		files := make([]FileDescriptor, 1+random.Intn(240))
		for index := range files {
			files[index] = FileDescriptor{uint64(index), 1 + uint32(random.Intn(int(capacity-1)))}
		}
		var bfd int
		for _, algorithm := range algorithms {
			config := Config{Algorithm: algorithm, Capacity: capacity, RepackChunks: []int{3, 4, 6, 8}[trial%4]}
			plan, stats, err := Pack(files, config)
			if err != nil {
				t.Fatal(err)
			}
			if err := Validate(files, capacity, plan); err != nil {
				t.Fatalf("%s trial %d: %v", algorithm, trial, err)
			}
			if algorithm != Repacked && !reflect.DeepEqual(plan, reference(files, capacity, algorithm)) {
				t.Fatalf("%s trial %d: differs from reference", algorithm, trial)
			}
			if algorithm == BFD {
				bfd = len(plan.Chunks)
			}
			if algorithm == Repacked && (len(plan.Chunks)+stats.SavedChunks != bfd || len(plan.Chunks) > bfd) {
				t.Fatalf("trial %d: BFD=%d, repacked=%d, saved=%d", trial, bfd, len(plan.Chunks), stats.SavedChunks)
			}
			shuffled := slices.Clone(files)
			random.Shuffle(len(shuffled), func(left, right int) { shuffled[left], shuffled[right] = shuffled[right], shuffled[left] })
			permuted, _, err := Pack(shuffled, config)
			if err != nil || !reflect.DeepEqual(plan, permuted) {
				t.Fatalf("%s trial %d: permutation changed plan: %v", algorithm, trial, err)
			}
			for index, file := range files {
				if file.ID != uint64(index) {
					t.Fatal("input descriptors were reordered")
				}
			}
		}
	}
}

func TestGreedyCounterexampleAndBudget(t *testing.T) {
	files := descriptors(2400<<10, 2000<<10, 1200<<10, 800<<10, 800<<10, 800<<10)
	for _, algorithm := range algorithms {
		plan, stats, err := Pack(files, Config{Algorithm: algorithm})
		if err != nil {
			t.Fatal(err)
		}
		expected := 3
		if algorithm == Repacked {
			expected = 2
			if stats.SavedChunks != 1 || stats.RepackSuccess != 1 {
				t.Fatalf("unexpected search stats: %+v", stats)
			}
		}
		if err := Validate(files, ChunkCapacity, plan); err != nil || len(plan.Chunks) != expected {
			t.Fatalf("%s: %d chunks; validation: %v", algorithm, len(plan.Chunks), err)
		}
	}
	plan, stats, err := Pack(files, Config{Algorithm: Repacked, MaxSearchNodes: 1, GlobalSearchBudget: 1})
	if err != nil || len(plan.Chunks) != 3 || stats.SearchBudgetExceeded != 1 || stats.SearchNodes != 1 {
		t.Fatalf("budget did not preserve BFD: %d, %+v, %v", len(plan.Chunks), stats, err)
	}
	exact, err := Exact(files, ChunkCapacity, 1, 0)
	if err != nil || exact.Optimal || exact.Lower != 2 || exact.Upper != 3 || exact.StopReason != "node_budget" {
		t.Fatalf("unproven result: %+v, %v", exact, err)
	}
	exact, err = Exact(files, ChunkCapacity, 10_000, time.Second)
	if err != nil || !exact.Optimal || exact.Lower != 2 || exact.Upper != 2 {
		t.Fatalf("expected optimum of 2: %+v, %v", exact, err)
	}
}

func TestBoundariesAndValidator(t *testing.T) {
	for _, algorithm := range algorithms {
		for _, invalid := range [][]FileDescriptor{descriptors(0), descriptors(ChunkCapacity), descriptors(^uint32(0)), {{7, 4}, {7, 5}}} {
			if _, _, err := Pack(invalid, Config{Algorithm: algorithm}); err == nil {
				t.Fatalf("%s accepted %+v", algorithm, invalid)
			}
		}
		for _, valid := range [][]FileDescriptor{nil, descriptors(1), descriptors(ChunkCapacity-1, 1), descriptors(1, 1<<20, 1<<20+1, 2<<20, 2<<20+1, 3<<20, 3<<20+1)} {
			plan, _, err := Pack(valid, Config{Algorithm: algorithm})
			if err != nil {
				t.Fatal(err)
			}
			if err := Validate(valid, ChunkCapacity, plan); err != nil {
				t.Fatal(err)
			}
		}
	}
	files := descriptors(50, 49, 40)
	for _, mutate := range []func(*Plan){
		func(plan *Plan) { plan.Entries[1].FileID = plan.Entries[0].FileID },
		func(plan *Plan) { plan.Entries[0].Length++ },
		func(plan *Plan) { plan.Entries[1].Offset++ },
		func(plan *Plan) { plan.Entries[1].Offset-- },
		func(plan *Plan) { plan.Entries = plan.Entries[:2] },
		func(plan *Plan) { plan.Chunks[0].End = 0 },
		func(plan *Plan) { plan.Chunks[0].UsedBytes++ },
		func(plan *Plan) { plan.Chunks[0].End = 3; plan.Entries[2].Offset = 99 },
	} {
		plan, _, err := Pack(files, Config{Algorithm: FFD, Capacity: 100})
		if err != nil {
			t.Fatal(err)
		}
		mutate(&plan)
		if err := Validate(files, 100, plan); err == nil {
			t.Fatal("validator accepted corrupted plan")
		}
	}
}

func TestUniformOptimumAndWideByteTotals(t *testing.T) {
	const count = 2049
	for _, size := range []uint32{4 << 10, 100 << 10, 512 << 10, 1 << 20, 1536 << 10, 2 << 20, (2 << 20) + 1, 2202010, 3 << 20, ChunkCapacity - 1} {
		files := make([]FileDescriptor, count)
		for index := range files {
			files[index] = FileDescriptor{uint64(index), size}
		}
		maxPerChunk := int(ChunkCapacity / size)
		wantChunks := (count + maxPerChunk - 1) / maxPerChunk
		wantBytes := uint64(count) * uint64(size)
		for _, algorithm := range algorithms {
			plan, _, err := Pack(files, Config{Algorithm: algorithm})
			if err != nil {
				t.Fatal(err)
			}
			if err := Validate(files, ChunkCapacity, plan); err != nil {
				t.Fatal(err)
			}
			var total uint64
			for _, chunk := range plan.Chunks {
				total += uint64(chunk.UsedBytes)
			}
			if len(plan.Chunks) != wantChunks || total != wantBytes {
				t.Fatalf("%s size %d: got (%d chunks, %d bytes), want (%d chunks, %d bytes)", algorithm, size, len(plan.Chunks), total, wantChunks, wantBytes)
			}
		}
		bounds, err := LowerBounds(files, ChunkCapacity)
		if err != nil || bounds.Combined != uint64(wantChunks) {
			t.Fatalf("size %d: invalid exact uniform bound %+v, %v", size, bounds, err)
		}
	}
}

func subsetOptimum(files []FileDescriptor, capacity uint32) int {
	limit := 1 << len(files)
	weight := make([]uint32, limit)
	optimal := make([]int, limit)
	for mask := 1; mask < limit; mask++ {
		for index, file := range files {
			if mask&(1<<index) != 0 {
				weight[mask] = weight[mask^(1<<index)] + file.Size
				break
			}
		}
		optimal[mask] = len(files)
		anchor := mask & -mask
		for subset := mask; subset > 0; subset = (subset - 1) & mask {
			if subset&anchor != 0 && weight[subset] <= capacity {
				optimal[mask] = min(optimal[mask], optimal[mask^subset]+1)
			}
		}
	}
	return optimal[limit-1]
}

func TestExactAgainstSubsetEnumeration(t *testing.T) {
	random := rand.New(rand.NewSource(43))
	for trial := 0; trial < 160; trial++ {
		sizes := make([]uint32, trial%11)
		for index := range sizes {
			sizes[index] = 1 + uint32(random.Intn(99))
		}
		files := descriptors(sizes...)
		want := subsetOptimum(files, 100)
		result, err := Exact(files, 100, 50_000, 0)
		if err != nil || !result.Optimal || result.Lower != want || result.Upper != want {
			t.Fatalf("exact(%v) = %+v, %v; want %d", sizes, result, err, want)
		}
		lower, err := LowerBounds(files, 100)
		if err != nil || lower.Combined > uint64(want) {
			t.Fatalf("invalid bound %+v, %v for optimum %d", lower, err, want)
		}
	}
}

func FuzzPacking(f *testing.F) {
	f.Add([]byte{1, 2, 4, 6, 0, 98, 99, 100})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 256 {
			return
		}
		files := make([]FileDescriptor, len(data))
		for index, value := range data {
			files[index] = FileDescriptor{uint64(index), uint32(value) + 1}
		}
		for _, algorithm := range algorithms {
			plan, _, err := Pack(files, Config{Algorithm: algorithm, Capacity: 257})
			if err != nil {
				t.Fatal(err)
			}
			if err := Validate(files, 257, plan); err != nil {
				t.Fatal(err)
			}
		}
	})
}
