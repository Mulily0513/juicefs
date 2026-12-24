//go:build !noredis
// +build !noredis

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
	"strconv"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

func (m *redisMeta) doReadPhysicalReclaim(ctx Context, id uint64, size uint32) ([]byte, error) {
	var refs, data *redis.StringCmd
	_, err := m.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		refs = pipe.HGet(ctx, m.sliceRefs(), m.sliceKey(id, size))
		data = pipe.Get(ctx, m.physicalBlockKey(id))
		return nil
	})
	if err != nil && err != redis.Nil {
		return nil, err
	}
	return redisPhysicalReclaim(refs, data)
}

func (m *redisMeta) doReadPhysicalBlocks(ctx Context, ids []uint64) ([][]byte, error) {
	keys := make([]string, len(ids))
	for index, id := range ids {
		keys[index] = m.physicalBlockKey(id)
	}
	values, err := m.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	result := make([][]byte, len(values))
	for index, value := range values {
		switch encoded := value.(type) {
		case nil:
		case string:
			result[index] = []byte(encoded)
		default:
			return nil, syscall.EIO
		}
	}
	return result, nil
}

func redisPhysicalReclaim(refs, data *redis.StringCmd) ([]byte, error) {
	count, err := refs.Int64()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if count >= 0 {
		return nil, nil
	}
	encoded, err := data.Bytes()
	if err == redis.Nil || (err == nil && len(encoded) == 0) {
		return nil, syscall.EIO
	}
	return encoded, err
}

func (m *redisMeta) physicalBlockKey(id uint64) string {
	return m.prefix + "omni:blocks:" + strconv.FormatUint(id, 10)
}

func (m *redisMeta) deletePhysicalSlice(id uint64, size uint32, blocks []byte) error {
	ctx := Background()
	refsKey, field, blockKey := m.sliceRefs(), m.sliceKey(id, size), m.physicalBlockKey(id)
	return m.txn(ctx, func(tx *redis.Tx) error {
		refs, data := tx.HGet(ctx, refsKey, field), tx.Get(ctx, blockKey)
		if refs.Err() == redis.Nil && data.Err() == redis.Nil {
			return nil
		}
		current, err := redisPhysicalReclaim(refs, data)
		if err != nil {
			return err
		}
		if current == nil || string(current) != string(blocks) {
			return syscall.EAGAIN
		}
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.Del(ctx, blockKey)
			pipe.HDel(ctx, refsKey, field)
			m.genLog(ctx, pipe, time.Now(), "DELETESLICE(%d,%d)", id, size)
			return nil
		})
		return err
	}, blockKey, refsKey)
}
