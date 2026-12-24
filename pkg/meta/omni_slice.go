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
	"syscall"

	"github.com/juicedata/juicefs/pkg/omnistore/layout"

	omniconfig "github.com/juicedata/juicefs/pkg/omnistore/config"
)

type SliceStorage struct {
	Blocks       []uint64
	Pending      []byte
	SharedSize   uint32
	SharedOffset uint32
}

const PendingMaxFileSize = omniconfig.PendingMaxFileSize

func marshalPhysicalBlocks(slice Slice, blockBytes uint32, blocks []uint64) ([]byte, syscall.Errno) {
	if !validPhysicalSlice(slice) {
		return nil, syscall.EINVAL
	}
	return layout.EncodeBlocks(slice.Size, blockBytes, blocks)
}

func validPhysicalSlice(slice Slice) bool {
	return slice.Id != 0 && slice.Size != 0 && slice.Size <= ChunkSize && slice.Len != 0 &&
		uint64(slice.Off)+uint64(slice.Len) <= uint64(slice.Size)
}
