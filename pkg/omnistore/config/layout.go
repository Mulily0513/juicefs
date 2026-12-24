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

package config

import "fmt"

const (
	BlockMapVersion       = 2
	PackingVersion        = 3
	PendingVersion        = 4
	MaxPhysicalBlockBytes = 4 << 20
	MaxPendingCapacity    = 1<<63 - 1
)

func IsPhysical(version int) bool { return version == BlockMapVersion || IsPacking(version) }
func IsPacking(version int) bool  { return version == PackingVersion || version == PendingVersion }

type PhysicalLayout struct {
	Version                         int
	BlockKiB                        int
	PendingMaxBytes                 uint64
	Storage, UUID, Bucket           string
	UnsupportedOptions, CustomTiers bool
}

func (f PhysicalLayout) Validate(engine string, sliceKiB int) error {
	if (f.Version == PendingVersion) != (f.PendingMaxBytes > 0) || f.PendingMaxBytes > MaxPendingCapacity {
		return fmt.Errorf("invalid Omni pending byte capacity for metadata version %d", f.Version)
	}
	if !IsPhysical(f.Version) {
		return nil
	}
	if IsPacking(f.Version) && (engine != "tikv" || f.BlockKiB != MaxPhysicalBlockBytes/1024) {
		return fmt.Errorf("Omni packing requires TiKV metadata and 4096 KiB physical blocks")
	}
	if engine != "redis" && engine != "tikv" {
		return fmt.Errorf("Omni physical block maps require Redis or TiKV metadata; got %s", engine)
	}
	if f.Storage != "omnistore" || f.UUID == "" {
		return fmt.Errorf("Omni physical block maps require Omni storage and a volume UUID")
	}
	if f.BlockKiB < 1 || f.BlockKiB > MaxPhysicalBlockBytes/1024 || sliceKiB%f.BlockKiB != 0 {
		return fmt.Errorf("invalid Omni physical block size: %d KiB", f.BlockKiB)
	}
	if f.UnsupportedOptions {
		return fmt.Errorf("Omni physical blocks do not support compression, encryption, object credentials, object storage tiers/shards, or changelog")
	}
	if f.CustomTiers {
		return fmt.Errorf("Omni physical blocks do not support custom storage tiers")
	}
	return ValidateEndpoint(f.Bucket)
}
