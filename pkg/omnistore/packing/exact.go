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
	"slices"
	"time"
)

type Bounds struct {
	Capacity, LargeFiles, Cardinality, Combined uint64
}

func ceilDiv(numerator, denominator uint64) uint64 {
	result := numerator / denominator
	if numerator%denominator != 0 {
		result++
	}
	return result
}

func LowerBounds(files []FileDescriptor, capacity uint32) (Bounds, error) {
	if capacity < 2 || capacity > ChunkCapacity {
		return Bounds{}, fmt.Errorf("invalid chunk capacity %d", capacity)
	}
	total, err := inspect(files, capacity)
	if err != nil {
		return Bounds{}, err
	}
	return bounds(files, capacity, total), nil
}

func bounds(files []FileDescriptor, capacity uint32, total uint64) Bounds {
	result := Bounds{Capacity: ceilDiv(total, uint64(capacity))}
	var histogram [65]uint64
	for _, file := range files {
		maxTogether := capacity / file.Size
		if maxTogether < uint32(len(histogram)) {
			histogram[maxTogether]++
		}
	}
	result.LargeFiles = histogram[1]
	var count uint64
	for limit := 1; limit < len(histogram); limit++ {
		count += histogram[limit]
		result.Cardinality = max(result.Cardinality, ceilDiv(count, uint64(limit)))
	}
	if len(files) > 0 {
		uniform := true
		for _, file := range files[1:] {
			if file.Size != files[0].Size {
				uniform = false
				break
			}
		}
		if uniform {
			result.Cardinality = max(result.Cardinality, ceilDiv(uint64(len(files)), uint64(capacity/files[0].Size)))
		}
	}
	result.Combined = max(result.Capacity, result.LargeFiles, result.Cardinality)
	return result
}

type ExactResult struct {
	Lower, Upper int
	Optimal      bool
	Nodes        uint64
	StopReason   string
}

func Exact(files []FileDescriptor, capacity uint32, nodeLimit uint64, timeLimit time.Duration) (ExactResult, error) {
	if len(files) > 50 || nodeLimit == 0 || timeLimit < 0 {
		return ExactResult{}, fmt.Errorf("exact solver needs at most 50 files, a positive node budget and a nonnegative time limit")
	}
	limits, err := LowerBounds(files, capacity)
	if err != nil {
		return ExactResult{}, err
	}
	ordered := slices.Clone(files)
	slices.SortFunc(ordered, compareFiles)
	var upper []uint32
	for _, file := range ordered {
		index := 0
		for index < len(upper) && upper[index] < file.Size {
			index++
		}
		if index == len(upper) {
			upper = append(upper, capacity)
		}
		upper[index] -= file.Size
	}
	result := ExactResult{Lower: int(limits.Combined), Upper: len(upper)}
	var deadline time.Time
	if timeLimit != 0 {
		deadline = time.Now().Add(timeLimit)
	}
	for result.Lower < result.Upper {
		free := make([]uint32, result.Lower)
		for index := range free {
			free[index] = capacity
		}
		var visit func(int) bool
		visit = func(position int) bool {
			if position == len(ordered) {
				return true
			}
			if result.Nodes == nodeLimit {
				result.StopReason = "node_budget"
				return false
			}
			if result.Nodes%64 == 0 && !deadline.IsZero() && !time.Now().Before(deadline) {
				result.StopReason = "timeout"
				return false
			}
			result.Nodes++
			size := ordered[position].Size
			var seen [50]uint32
			used := 0
			for index, remaining := range free {
				if remaining < size || slices.Contains(seen[:used], remaining) {
					continue
				}
				seen[used] = remaining
				used++
				free[index] -= size
				if visit(position + 1) {
					return true
				}
				free[index] = remaining
				if result.StopReason != "" {
					return false
				}
			}
			return false
		}
		if visit(0) {
			result.Upper = result.Lower
		} else if result.StopReason != "" {
			return result, nil
		} else {
			result.Lower++
		}
	}
	result.Optimal = true
	return result, nil
}
