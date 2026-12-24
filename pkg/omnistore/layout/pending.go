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

	"github.com/juicedata/juicefs/pkg/omnistore/config"
)

const pendingHeaderBytes = 9

type PendingAlias struct {
	SliceID uint64
	Size    uint32
	Offset  uint32
}

func EncodePending(data []byte) []byte {
	encoded := make([]byte, pendingHeaderBytes+len(data))
	encoded[8] = 1
	copy(encoded[pendingHeaderBytes:], data)
	return encoded
}

func PendingPayload(encoded []byte) ([]byte, bool) {
	if len(encoded) <= pendingHeaderBytes || binary.BigEndian.Uint64(encoded) != 0 || encoded[8] != 1 {
		return nil, false
	}
	return encoded[pendingHeaderBytes:], true
}

func EncodeAlias(alias PendingAlias) []byte {
	encoded := make([]byte, pendingHeaderBytes+16)
	encoded[8] = 2
	binary.BigEndian.PutUint64(encoded[9:], alias.SliceID)
	binary.BigEndian.PutUint32(encoded[17:], alias.Size)
	binary.BigEndian.PutUint32(encoded[21:], alias.Offset)
	return encoded
}

func DecodeAlias(encoded []byte, size uint32) (PendingAlias, bool) {
	if len(encoded) != pendingHeaderBytes+16 || binary.BigEndian.Uint64(encoded) != 0 || encoded[8] != 2 {
		return PendingAlias{}, false
	}
	alias := PendingAlias{SliceID: binary.BigEndian.Uint64(encoded[9:]), Size: binary.BigEndian.Uint32(encoded[17:]), Offset: binary.BigEndian.Uint32(encoded[21:])}
	return alias, alias.SliceID != 0 && alias.Size <= config.MaxPhysicalBlockBytes && size != 0 && size <= config.PendingMaxFileSize &&
		uint64(alias.Offset)+uint64(size) <= uint64(alias.Size)
}
