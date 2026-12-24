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

package sync

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/stretchr/testify/require"
)

func TestBulkPackingSyncDrainsAndPreservesOrdinaryTasks(t *testing.T) {
	source, target := t.TempDir(), t.TempDir()
	files := map[string]string{
		"existing":     "new",
		"first/a":      "one",
		"second/b":     "twenty",
		"second/empty": "",
		"big":          strings.Repeat("B", int(packing.ChunkCapacity)),
	}
	for key, data := range files {
		name := filepath.Join(source, key)
		require.NoError(t, os.MkdirAll(filepath.Dir(name), 0755))
		require.NoError(t, os.WriteFile(name, []byte(data), 0644))
	}
	require.NoError(t, os.WriteFile(filepath.Join(target, "existing"), []byte("old"), 0644))
	src, err := object.CreateStorage("file", source+"/", "", "", "")
	require.NoError(t, err)
	dst, err := object.CreateStorage("file", target+"/", "", "", "")
	require.NoError(t, err)
	var chunks int
	var packedKeys []string
	config := &Config{Threads: 2, ListThreads: 1, MaxSize: math.MaxInt64, Limit: -1, IgnoreExisting: true, PackSmallFiles: true}
	config.PublishPacked = func(ctx context.Context, chunk *packing.PackedChunk, objects []object.Object) []error {
		chunks++
		outcomes := make([]error, len(objects))
		for index, obj := range objects {
			entry := chunk.Files[index]
			packedKeys = append(packedKeys, obj.Key())
			outcomes[index] = dst.Put(ctx, obj.Key(), strings.NewReader(string(chunk.Data[entry.Offset:entry.Offset+entry.Length])))
		}
		return outcomes
	}
	require.NoError(t, Sync(src, dst, config))
	require.Equal(t, 1, chunks)
	require.ElementsMatch(t, []string{"first/a", "second/b"}, packedKeys)
	files["existing"] = "old"
	for key, want := range files {
		data, err := os.ReadFile(filepath.Join(target, key))
		require.NoError(t, err)
		require.Equal(t, want, string(data), key)
	}
}
