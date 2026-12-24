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
	"bytes"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/omnistore/layout"
)

func (m *kvMeta) doReadPhysicalReclaim(ctx Context, id uint64, size uint32) ([]byte, error) {
	var blocks []byte
	err := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		values := tx.gets(m.sliceKey(id, size), m.physicalBlockKey(id))
		var err error
		blocks, err = kvPhysicalReclaim(values[0], values[1])
		return err
	}, 0)
	return blocks, err
}

func (m *kvMeta) doReadPhysicalBlocks(ctx Context, ids []uint64) ([][]byte, error) {
	keys := make([][]byte, len(ids))
	for index, id := range ids {
		keys[index] = m.physicalBlockKey(id)
	}
	var values [][]byte
	err := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		values = tx.gets(keys...)
		return nil
	}, 0)
	return values, err
}

func kvPhysicalReclaim(refs, data []byte) ([]byte, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if len(refs) != 8 {
		return nil, syscall.EIO
	}
	if parseCounter(refs) >= 0 {
		return nil, nil
	}
	if len(data) == 0 {
		return nil, syscall.EIO
	}
	return data, nil
}

func (m *kvMeta) physicalBlockKey(id uint64) []byte {
	return m.fmtKey("OmniBlocks", id)
}

func (m *kvMeta) deletePhysicalSlice(id uint64, size uint32, blocks []byte) error {
	refsKey, blockKey := m.sliceKey(id, size), m.physicalBlockKey(id)
	return m.txn(Background(), func(tx *kvTxn) error {
		values := tx.gets(refsKey, blockKey)
		if values[0] == nil && values[1] == nil {
			return nil
		}
		current, err := kvPhysicalReclaim(values[0], values[1])
		if err != nil {
			return err
		}
		if current == nil || !bytes.Equal(current, blocks) {
			return syscall.EAGAIN
		}
		if data, pending := layout.PendingPayload(current); m.getFormat().IsOmniPending() && pending {
			if len(data) != int(size) || size > PendingMaxFileSize ||
				tx.incrBy(m.pendingBytesKey(), -int64(size)) < 0 {
				return syscall.EIO
			}
			tx.delete(m.pendingIndexKey(id))
		} else if m.getFormat().IsOmniPending() {
			if target, ok := layout.DecodeAlias(current, size); ok {
				if target.SliceID == id || tx.incrBy(m.sliceKey(target.SliceID, target.Size), -1) < -1 {
					return syscall.EIO
				}
			}
		}
		tx.delete(refsKey)
		tx.delete(blockKey)
		m.genLog(tx, time.Now(), "DELETESLICE(%d,%d)", id, size)
		return nil
	})
}
