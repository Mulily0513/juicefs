/*
 * JuiceFS, Copyright 2021 Juicedata, Inc.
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

//mutate:disable
//nolint:errcheck
package meta

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestKVCloneRepeatedSliceReferences(t *testing.T) {
	for _, driver := range []string{"badger", "tikv"} {
		t.Run(driver, func(t *testing.T) {
			addr := os.Getenv("JFS_TEST_OMNI_TIKV")
			if driver == "badger" {
				addr = t.TempDir()
			} else if addr == "" {
				t.Skip("requires disposable TiKV namespace")
			}
			engine, err := newKVMeta(driver, addr, testConfig())
			require.NoError(t, err)
			m := engine.(*kvMeta)
			t.Cleanup(func() { _ = m.Shutdown() })
			_, err = m.Load(false)
			require.Error(t, err, "test requires an unformatted metadata namespace")
			require.NoError(t, m.Init(&Format{Name: "clone-ref-test", BlockSize: 4096}, false))
			ctx := Background()
			var inode Ino
			require.Zero(t, m.Mknod(ctx, RootInode, "source", TypeFile, 0600, 0, 0, "", &inode, nil))
			var sliceID uint64
			require.Zero(t, m.NewSlice(ctx, &sliceID))
			const size = 1024
			require.Zero(t, m.Write(ctx, inode, 0, 0, Slice{Id: sliceID, Size: size, Len: size}, time.Now()))
			require.Zero(t, m.CopyFileRange(ctx, inode, 0, inode, ChunkSize, size, 0, nil, nil))
			ref, err := m.get(m.sliceKey(sliceID, size))
			require.NoError(t, err)
			require.EqualValues(t, 1, parseCounter(ref))
			var count, total uint64
			require.Zero(t, m.Clone(ctx, RootInode, inode, RootInode, "clone", 0, 0, 4, &count, &total))
			ref, err = m.get(m.sliceKey(sliceID, size))
			require.NoError(t, err)
			require.EqualValues(t, 3, parseCounter(ref))
		})
	}
}
