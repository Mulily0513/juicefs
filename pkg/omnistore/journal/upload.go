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

package journal

import "context"

type PackingAttempt struct {
	PoolID  uint64
	ChunkID uint64
	PGID    uint64
	Epoch   uint64
	OSDIDs  [3]int32
}

type Upload[C context.Context] interface {
	BeginPackingUpload(C, uint32) (uint64, error)
	RegisterPackingAttempt(C, uint64, PackingAttempt) error
	AdoptPackingAttempt(C, uint64, PackingAttempt) error
	ClosePackingUpload(C, uint64) error
}

func (attempt PackingAttempt) Valid() bool {
	first, second, third := attempt.OSDIDs[0], attempt.OSDIDs[1], attempt.OSDIDs[2]
	return attempt.PoolID > 0 && attempt.ChunkID > 0 && attempt.Epoch > 0 &&
		first > 0 && second > 0 && third > 0 && first != second && second != third && first != third
}
