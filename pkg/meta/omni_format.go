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

package meta

import (
	"fmt"

	"github.com/juicedata/juicefs/pkg/object"
	omniconfig "github.com/juicedata/juicefs/pkg/omnistore/config"
)

func (f *Format) checkBackupLayout() error {
	if f != nil && f.IsOmniPhysical() {
		return fmt.Errorf("metadata dump and restore do not support Omni physical block maps")
	}
	return nil
}

func (f *Format) IsOmniPhysical() bool {
	return omniconfig.IsPhysical(f.MetaVersion)
}

func (f *Format) IsOmniPacking() bool {
	return omniconfig.IsPacking(f.MetaVersion)
}

func (f Format) IsOmniPending() bool {
	return f.MetaVersion == OmniPendingVersion
}

func (f *Format) ValidateOmniPhysical(engine string) error {
	options := omniconfig.PhysicalLayout{
		Version: f.MetaVersion, BlockKiB: f.BlockSize, PendingMaxBytes: f.PendingMaxBytes,
		Storage: f.Storage, UUID: f.UUID, Bucket: f.Bucket,
		UnsupportedOptions: (f.Compression != "" && f.Compression != "none") || f.EncryptKey != "" || f.EncryptAlgo != "" || f.KeyEncrypted ||
			f.AccessKey != "" || f.SecretKey != "" || f.SessionToken != "" || f.Shards != 0 || f.StorageClass != "" || len(f.Tiers) > 1 || f.ChangeLog,
	}
	for id, tier := range f.Tiers {
		if id != 0 || tier != (object.Tier{}) {
			options.CustomTiers = true
			break
		}
	}
	return options.Validate(engine, ChunkSize/1024)
}

func (f *Format) checkPhysicalBinding(old *Format) error {
	if !f.IsOmniPhysical() && !old.IsOmniPhysical() {
		return nil
	}
	if f.MetaVersion != old.MetaVersion || f.UUID != old.UUID || f.Storage != old.Storage ||
		f.Bucket != old.Bucket || f.BlockSize != old.BlockSize || f.HashPrefix != old.HashPrefix || f.PendingMaxBytes != old.PendingMaxBytes {
		return fmt.Errorf("cannot change the Omni physical layout, volume identity, storage endpoint, or block addressing; create a new volume")
	}
	return nil
}
