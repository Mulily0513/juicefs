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

package layout

import (
	"encoding/binary"
	"syscall"

	"github.com/juicedata/juicefs/pkg/omnistore/config"
)

func EncodeBlocks(size, blockBytes uint32, blocks []uint64) ([]byte, syscall.Errno) {
	if size == 0 || blockBytes == 0 || blockBytes > config.MaxPhysicalBlockBytes {
		return nil, syscall.EINVAL
	}
	if len(blocks) != int(1+(size-1)/blockBytes) {
		return nil, syscall.EINVAL
	}
	encoded := make([]byte, len(blocks)*8)
	for index, id := range blocks {
		if id == 0 {
			return nil, syscall.EINVAL
		}
		binary.BigEndian.PutUint64(encoded[index*8:], id)
	}
	return encoded, 0
}

func DecodeBlocks(encoded []byte, count int) ([]uint64, syscall.Errno) {
	if count < 0 || len(encoded)%8 != 0 || len(encoded)/8 != count {
		return nil, syscall.EIO
	}
	blocks := make([]uint64, count)
	for index := range blocks {
		id := binary.BigEndian.Uint64(encoded[index*8:])
		if id == 0 {
			return nil, syscall.EIO
		}
		blocks[index] = id
	}
	return blocks, 0
}
