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

package object

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPackingSourceRejectsReplacementAndChanges(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	source := &filestore{root: root + "/"}
	source.EnablePackingSource()
	name := filepath.Join(root, "file")
	require.NoError(t, os.WriteFile(name, []byte("old"), 0644))
	listed, _, _, err := source.List(ctx, "", "", "", "/", 100, false)
	require.NoError(t, err)
	require.Len(t, listed, 2)
	snapshot := listed[1]
	replacement := filepath.Join(root, "replacement")
	require.NoError(t, os.WriteFile(replacement, []byte("new"), 0644))
	require.NoError(t, os.Chtimes(replacement, snapshot.Mtime(), snapshot.Mtime()))
	require.NoError(t, os.Rename(replacement, name))
	_, err = source.OpenPackingSource(ctx, snapshot)
	require.ErrorContains(t, err, "source changed since listing")
	snapshot, err = source.Head(ctx, "file")
	require.NoError(t, err)
	reader, err := source.OpenPackingSource(ctx, snapshot)
	require.NoError(t, err)
	contents, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "new", string(contents))
	require.NoError(t, os.WriteFile(name, []byte("xor"), 0644))
	require.NoError(t, os.Chtimes(name, snapshot.Mtime(), snapshot.Mtime()))
	require.ErrorContains(t, reader.Close(), "source changed during read")
}
