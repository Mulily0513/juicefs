/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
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

package meta

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta/pb"
	"github.com/stretchr/testify/require"
)

func TestOmniPhysicalBackupRejected(t *testing.T) {
	metadata, err := newKVMeta("badger", t.TempDir(), testConfig())
	require.NoError(t, err)
	m := metadata.(*kvMeta)
	t.Cleanup(func() { _ = m.Shutdown() })
	format := Format{MetaVersion: OmniBlockMapVersion}
	setting, err := json.Marshal(format)
	require.NoError(t, err)
	var jsonBackup bytes.Buffer
	jsonBackup.WriteString(`{"Setting":`)
	jsonBackup.Write(setting)
	jsonBackup.WriteByte('}')
	require.ErrorContains(t, m.LoadMeta(&jsonBackup), "do not support Omni physical block maps")
	var binaryBackup bytes.Buffer
	_, err = newBakSegment(&pb.Format{Data: setting}).Marshal(&binaryBackup)
	require.NoError(t, err)
	ctx := WrapContext(t.Context())
	require.ErrorContains(t, m.LoadMetaV2(ctx, &binaryBackup, &LoadOption{Threads: 1}), "do not support Omni physical block maps")
	settings, err := m.doLoad()
	require.NoError(t, err)
	require.Empty(t, settings)

	m.setFormat(&format)
	var output bytes.Buffer
	require.ErrorContains(t, m.DumpMeta(&output, RootInode, 1, false, false, false), "do not support Omni physical block maps")
	require.ErrorContains(t, m.DumpMetaV2(ctx, &output, nil), "do not support Omni physical block maps")
	require.Empty(t, output.Bytes())
}
