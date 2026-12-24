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

import "fmt"

func Validate(files []FileDescriptor, capacity uint32, plan Plan) error {
	if capacity < 2 || capacity > ChunkCapacity {
		return fmt.Errorf("invalid chunk capacity %d", capacity)
	}
	if len(plan.Entries) != len(files) {
		return fmt.Errorf("got %d entries for %d files", len(plan.Entries), len(files))
	}
	lengths := make(map[uint64]uint32, len(files))
	var expected uint64
	for _, file := range files {
		if file.Size == 0 || file.Size >= capacity {
			return fmt.Errorf("invalid input size for file %d", file.ID)
		}
		if _, present := lengths[file.ID]; present {
			return fmt.Errorf("duplicate input file %d", file.ID)
		}
		lengths[file.ID] = file.Size
		expected += uint64(file.Size)
	}
	var cursor, usedTotal uint64
	for index, chunk := range plan.Chunks {
		if uint64(chunk.Start) != cursor || chunk.End <= chunk.Start || uint64(chunk.End) > uint64(len(plan.Entries)) {
			return fmt.Errorf("chunk %d: invalid or empty entry range", index)
		}
		var used uint64
		for _, entry := range plan.Entries[chunk.Start:chunk.End] {
			length, exists := lengths[entry.FileID]
			if !exists || length != entry.Length {
				return fmt.Errorf("chunk %d: unknown, duplicate or wrong length for file %d", index, entry.FileID)
			}
			delete(lengths, entry.FileID)
			if uint64(entry.Offset) != used {
				return fmt.Errorf("chunk %d: noncontiguous offset %d (expected %d)", index, entry.Offset, used)
			}
			used += uint64(entry.Length)
			if used > uint64(capacity) {
				return fmt.Errorf("chunk %d: capacity exceeded", index)
			}
		}
		if used != uint64(chunk.UsedBytes) {
			return fmt.Errorf("chunk %d: used byte count differs", index)
		}
		cursor = uint64(chunk.End)
		usedTotal += used
	}
	if len(lengths) != 0 || cursor != uint64(len(plan.Entries)) || expected != usedTotal {
		return fmt.Errorf("plan does not conserve all files and bytes")
	}
	return nil
}
