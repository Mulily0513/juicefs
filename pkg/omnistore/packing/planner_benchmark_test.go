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
	"math/rand"
	"testing"
)

func BenchmarkPack(b *testing.B) {
	for _, count := range []int{1_000, 10_000, 100_000, 1_000_000} {
		files := make([]FileDescriptor, count)
		random := rand.New(rand.NewSource(42))
		for index := range files {
			files[index] = FileDescriptor{uint64(index), 1 + uint32(random.Intn(int(ChunkCapacity-1)))}
		}
		for _, algorithm := range algorithms {
			b.Run(fmt.Sprintf("%s/%d", algorithm, count), func(b *testing.B) {
				config := Config{Algorithm: algorithm}
				plan, _, err := Pack(files, config)
				if err != nil {
					b.Fatal(err)
				}
				if err := Validate(files, ChunkCapacity, plan); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if _, _, err := Pack(files, config); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(count), "ns/file")
			})
		}
	}
}
