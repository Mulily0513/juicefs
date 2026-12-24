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
	"time"

	"github.com/google/btree"
	"github.com/huandu/skiplist"
)

type sizeRun struct {
	start, end int
}

func poolIndex(size, capacity uint32) int {
	return int(((uint64(size) * 4) - 1) / uint64(capacity))
}

func sizePool(files []FileDescriptor, capacity uint32, assignments []uint32, stats *Stats) int {
	started := time.Now()
	var pools [4]*skiplist.SkipList
	for index := range pools {
		pools[index] = skiplist.New(skiplist.Uint32)
		pools[index].SetRandSource(rand.NewSource(int64(index) + 1))
	}
	for start := 0; start < len(files); {
		size := files[start].Size
		end := start + 1
		for end < len(files) && files[end].Size == size {
			end++
		}
		pools[poolIndex(size, capacity)].Set(capacity-size, &sizeRun{start, end})
		start = end
	}
	stats.IndexBuild += time.Since(started)
	started = time.Now()
	chunkCount := 0
	remainingFiles := len(files)
	for remainingFiles != 0 {
		remaining := capacity
		for remaining != 0 {
			var match *skiplist.Element
			var pool *skiplist.SkipList
			for index := poolIndex(remaining, capacity); index >= 0; index-- {
				pool = pools[index]
				match = pool.Find(capacity - remaining)
				if match != nil {
					break
				}
			}
			if match == nil {
				break
			}
			run := match.Value.(*sizeRun)
			assignments[run.start] = uint32(chunkCount)
			remaining -= files[run.start].Size
			run.start++
			remainingFiles--
			if run.start == run.end {
				pool.RemoveElement(match)
			}
		}
		chunkCount++
	}
	stats.Packing = time.Since(started)
	return chunkCount
}

type fitTree struct {
	maxFree []uint32
	leaves  int
}

func (tree *fitTree) grow() {
	previous := tree.maxFree
	previousLeaves := tree.leaves
	tree.leaves *= 2
	tree.maxFree = make([]uint32, tree.leaves*2)
	copy(tree.maxFree[tree.leaves:], previous[previousLeaves:])
	for index := tree.leaves - 1; index > 0; index-- {
		tree.maxFree[index] = max(tree.maxFree[index*2], tree.maxFree[index*2+1])
	}
}

func (tree *fitTree) first(size uint32) int {
	if tree.maxFree[1] < size {
		return -1
	}
	index := 1
	for index < tree.leaves {
		index *= 2
		if tree.maxFree[index] < size {
			index++
		}
	}
	return index - tree.leaves
}

func (tree *fitTree) update(chunk int, remaining uint32) {
	index := chunk + tree.leaves
	tree.maxFree[index] = remaining
	for index /= 2; index > 0; index /= 2 {
		tree.maxFree[index] = max(tree.maxFree[index*2], tree.maxFree[index*2+1])
	}
}

func firstFit(files []FileDescriptor, capacity uint32, assignments []uint32, stats *Stats) int {
	started := time.Now()
	tree := fitTree{make([]uint32, 2), 1}
	stats.IndexBuild += time.Since(started)
	started = time.Now()
	chunkCount := 0
	for index, file := range files {
		chunk := tree.first(file.Size)
		remaining := capacity
		if chunk < 0 {
			chunk = chunkCount
			if chunk == tree.leaves {
				tree.grow()
			}
			chunkCount++
		} else {
			remaining = tree.maxFree[chunk+tree.leaves]
		}
		tree.update(chunk, remaining-file.Size)
		assignments[index] = uint32(chunk)
	}
	stats.Packing = time.Since(started)
	return chunkCount
}

type available struct {
	remaining uint32
	chunk     uint32
}

func bestFit(files []FileDescriptor, capacity uint32, assignments []uint32, stats *Stats) int {
	started := time.Now()
	index := btree.NewG(32, func(left, right available) bool {
		return left.remaining < right.remaining || (left.remaining == right.remaining && left.chunk < right.chunk)
	})
	stats.IndexBuild += time.Since(started)
	started = time.Now()
	var chunkCount uint32
	for position, file := range files {
		candidate := available{capacity, chunkCount}
		index.AscendGreaterOrEqual(available{remaining: file.Size}, func(found available) bool {
			candidate = found
			return false
		})
		if candidate.chunk != chunkCount {
			index.Delete(candidate)
		} else {
			chunkCount++
		}
		assignments[position] = candidate.chunk
		candidate.remaining -= file.Size
		if candidate.remaining != 0 {
			index.ReplaceOrInsert(candidate)
		}
	}
	stats.Packing = time.Since(started)
	return int(chunkCount)
}
