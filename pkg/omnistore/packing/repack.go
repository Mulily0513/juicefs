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
	"encoding/binary"
	"slices"
	"sort"
	"time"
)

type rankedChunk struct {
	index     int
	remaining uint32
}

func repack(plan Plan, config Config, stats *Stats) Plan {
	var used, large uint64
	for _, chunk := range plan.Chunks {
		used += uint64(chunk.UsedBytes)
	}
	if ceilDiv(used, uint64(config.Capacity)) == uint64(len(plan.Chunks)) {
		return plan
	}
	for _, entry := range plan.Entries {
		if entry.Length > config.Capacity/2 {
			large++
		}
	}
	if large == uint64(len(plan.Chunks)) {
		return plan
	}
	var deadline time.Time
	if config.RepackTimeLimit != 0 {
		deadline = time.Now().Add(config.RepackTimeLimit)
	}
	ranked := make([]rankedChunk, 0, len(plan.Chunks))
	for index, chunk := range plan.Chunks {
		ranked = append(ranked, rankedChunk{index, config.Capacity - chunk.UsedBytes})
	}
	slices.SortFunc(ranked, func(left, right rankedChunk) int {
		if left.remaining != right.remaining {
			return int(right.remaining) - int(left.remaining)
		}
		return left.index - right.index
	})
	replacements := make(map[int][]PackedEntry)
	entriesFor := func(index int) []PackedEntry {
		if replacement, exists := replacements[index]; exists {
			return replacement
		}
		chunk := plan.Chunks[index]
		return plan.Entries[chunk.Start:chunk.End]
	}
	appendCandidate := func(selected []int, index int) []int {
		if !slices.Contains(selected, index) && len(entriesFor(index)) != 0 {
			return append(selected, index)
		}
		return selected
	}
	for rank, target := range ranked {
		if rank >= config.MaxRepackAttempts || stats.RepackAttempts >= config.MaxRepackAttempts || stats.SearchNodes >= config.GlobalSearchBudget || (!deadline.IsZero() && !time.Now().Before(deadline)) {
			break
		}
		targetEntries := entriesFor(target.index)
		if len(targetEntries) == 0 || len(targetEntries) >= config.MaxRepackFiles {
			continue
		}
		var largest, targetUsed uint32
		for _, entry := range targetEntries {
			largest = max(largest, entry.Length)
			targetUsed += entry.Length
		}
		if targetUsed == config.Capacity {
			continue
		}
		for strategy := 0; strategy < 3 && stats.RepackAttempts < config.MaxRepackAttempts; strategy++ {
			var candidates [8]int
			candidates[0] = target.index
			selected := candidates[:1]
			anchor := 0
			if strategy != 0 {
				desired := largest
				if strategy == 2 {
					desired = config.Capacity - largest
				}
				anchor = sort.Search(len(ranked), func(index int) bool { return ranked[index].remaining <= desired })
			}
			for step := 0; step < config.RepackChunks*4 && len(selected) < config.RepackChunks; step++ {
				position := step
				if strategy != 0 {
					position = anchor + step/2
					if step%2 != 0 {
						position = anchor - (step+1)/2
					}
				}
				if position >= 0 && position < len(ranked) {
					selected = appendCandidate(selected, ranked[position].index)
				}
			}
			if len(selected) < 2 {
				continue
			}
			stats.RepackAttempts++
			var count int
			var total uint64
			for _, index := range selected {
				entries := entriesFor(index)
				count += len(entries)
				for _, entry := range entries {
					total += uint64(entry.Length)
				}
			}
			if count > config.MaxRepackFiles || total > uint64(config.Capacity)*uint64(len(selected)-1) {
				continue
			}
			var local [64]PackedEntry
			files := local[:0]
			for _, index := range selected {
				files = append(files, entriesFor(index)...)
			}
			slices.SortFunc(files, func(left, right PackedEntry) int {
				return compareFiles(FileDescriptor{left.FileID, left.Length}, FileDescriptor{right.FileID, right.Length})
			})
			budget := min(config.MaxSearchNodes, config.GlobalSearchBudget-stats.SearchNodes)
			placements, nodes, solved, exhausted := searchLocal(files, len(selected)-1, config.Capacity, budget, deadline)
			stats.SearchNodes += nodes
			if exhausted {
				stats.SearchBudgetExceeded++
			}
			if !solved {
				if stats.SearchNodes >= config.GlobalSearchBudget || (!deadline.IsZero() && !time.Now().Before(deadline)) {
					break
				}
				continue
			}
			var grouped [8][]PackedEntry
			for position, file := range files {
				bucket := placements[position]
				grouped[bucket] = append(grouped[bucket], file)
			}
			for position, index := range selected {
				replacements[index] = grouped[position]
				if len(grouped[position]) == 0 {
					stats.SavedChunks++
				}
			}
			stats.RepackSuccess++
			break
		}
	}
	if stats.SavedChunks == 0 {
		return plan
	}
	result := Plan{Chunks: make([]ChunkPlan, 0, len(plan.Chunks)-stats.SavedChunks), Entries: make([]PackedEntry, 0, len(plan.Entries))}
	for index := range plan.Chunks {
		entries := entriesFor(index)
		if len(entries) == 0 {
			continue
		}
		start := uint32(len(result.Entries))
		var used uint32
		for _, entry := range entries {
			entry.Offset = used
			used += entry.Length
			result.Entries = append(result.Entries, entry)
		}
		result.Chunks = append(result.Chunks, ChunkPlan{start, uint32(len(result.Entries)), used})
	}
	return result
}

func searchLocal(files []PackedEntry, bins int, capacity uint32, budget uint64, deadline time.Time) ([64]int, uint64, bool, bool) {
	var sizes [8]uint32
	free := sizes[:bins]
	for index := range free {
		free[index] = capacity
	}
	var placements [64]int
	var remaining [65]uint64
	for index := len(files) - 1; index >= 0; index-- {
		remaining[index] = remaining[index+1] + uint64(files[index].Length)
	}
	impossible := make(map[[33]byte]struct{})
	var nodes uint64
	exhausted := false
	var visit func(int) bool
	visit = func(position int) bool {
		if position == len(files) {
			return true
		}
		if nodes == budget || (nodes%64 == 0 && !deadline.IsZero() && !time.Now().Before(deadline)) {
			exhausted = true
			return false
		}
		nodes++
		var total uint64
		var sorted [8]uint32
		size := files[position].Length
		for index, value := range free {
			if value >= files[len(files)-1].Length {
				total += uint64(value)
			}
			sorted[index] = value
		}
		if remaining[position] > total {
			return false
		}
		slices.Sort(sorted[:bins])
		var key [33]byte
		key[0] = byte(position)
		for index := 0; index < bins; index++ {
			binary.LittleEndian.PutUint32(key[1+4*index:], sorted[index])
		}
		if _, failed := impossible[key]; failed {
			return false
		}
		var previous uint32
		for _, value := range sorted[:bins] {
			if value < size || value == previous {
				continue
			}
			previous = value
			index := slices.Index(free, value)
			free[index] -= size
			placements[position] = index
			if visit(position + 1) {
				return true
			}
			free[index] += size
			if exhausted {
				return false
			}
		}
		impossible[key] = struct{}{}
		return false
	}
	solved := visit(0)
	return placements, nodes, solved, exhausted
}
