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

package meta

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOmniPhysicalFormat(t *testing.T) {
	physical := Format{
		MetaVersion: OmniBlockMapVersion, UUID: "volume", Storage: "omnistore", BlockSize: 4096,
		Bucket: "omnistore://immutable?pool-id=7&mon=localhost:3333", Compression: "none",
	}
	assert.NoError(t, physical.ValidateOmniPhysical("redis"))
	assert.NoError(t, physical.ValidateOmniPhysical("tikv"))
	assert.Error(t, physical.ValidateOmniPhysical("sqlite3"))
	assert.Error(t, physical.ValidateOmniPhysical("badger"))
	for name, modify := range map[string]func(*Format){
		"legacy prefix":    func(f *Format) { f.Bucket = "omnistore://immutable/old-keys?pool-id=7&mon=localhost:3333" },
		"multiple pools":   func(f *Format) { f.Bucket += "&pool-id=8" },
		"compression":      func(f *Format) { f.Compression = "lz4" },
		"encryption":       func(f *Format) { f.EncryptKey = "test" },
		"backend":          func(f *Format) { f.Storage = "s3" },
		"unaligned blocks": func(f *Format) { f.BlockSize = 3072 },
		"changelog":        func(f *Format) { f.ChangeLog = true },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := physical
			modify(&invalid)
			assert.Error(t, invalid.ValidateOmniPhysical("redis"))
		})
	}
	packing := physical
	packing.MetaVersion = OmniPackingVersion
	assert.True(t, packing.IsOmniPhysical())
	assert.True(t, packing.IsOmniPacking())
	assert.False(t, physical.IsOmniPacking())
	assert.NoError(t, packing.CheckVersion())
	assert.NoError(t, packing.ValidateOmniPhysical("tikv"))
	assert.Error(t, packing.ValidateOmniPhysical("redis"))
	assert.Error(t, packing.checkBackupLayout())
	assert.Error(t, packing.update(&physical, true))
	assert.Error(t, physical.update(&packing, true))
	smallBlock := packing
	smallBlock.BlockSize = 1024
	assert.Error(t, smallBlock.ValidateOmniPhysical("tikv"))

	legacy := physical
	legacy.MetaVersion = 1
	assert.ErrorContains(t, legacy.CheckVersion(), "legacy Omni volumes")
	assert.NoError(t, physical.CheckVersion())
	assert.Error(t, physical.update(&legacy, true))
	assert.Error(t, legacy.update(&physical, true))
	for name, modify := range map[string]func(*Format){
		"endpoint":    func(f *Format) { f.Bucket = "omnistore://immutable?pool-id=8&mon=localhost:3333" },
		"uuid":        func(f *Format) { f.UUID = "other" },
		"block size":  func(f *Format) { f.BlockSize /= 2 },
		"hash prefix": func(f *Format) { f.HashPrefix = true },
	} {
		t.Run(name, func(t *testing.T) {
			updated := physical
			modify(&updated)
			assert.Error(t, updated.update(&physical, true))
		})
	}
	updated := physical
	updated.Capacity = 128 << 20
	assert.NoError(t, updated.update(&physical, false))
}
