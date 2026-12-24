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

//
//mutate:disable
//nolint:errcheck
package meta

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type loseNextKVCommitReply struct {
	tkvClient
	armed bool
	apply bool
}

func (client *loseNextKVCommitReply) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	if !client.armed {
		return client.tkvClient.txn(ctx, fn, retry)
	}
	client.armed = false
	if client.apply {
		if err := client.tkvClient.txn(ctx, fn, retry); err != nil {
			return err
		}
	}
	return syscall.EIO
}

func TestPhysicalBlockPublication(t *testing.T) {
	for _, driver := range []string{"badger", "redis", "tikv"} {
		t.Run(driver, func(t *testing.T) {
			var m Meta
			var err error
			switch driver {
			case "badger":
				m, err = newKVMeta(driver, t.TempDir(), testConfig())
			case "redis":
				addr := os.Getenv("JFS_TEST_OMNI_REDIS")
				if addr == "" {
					t.Skip("set JFS_TEST_OMNI_REDIS to a disposable Redis instance")
				}
				m, err = newRedisMeta(driver, addr, testConfig())
			case "tikv":
				addr := os.Getenv("JFS_TEST_OMNI_TIKV")
				if addr == "" {
					t.Skip("set JFS_TEST_OMNI_TIKV to a disposable TiKV instance and namespace")
				}
				m, err = newKVMeta(driver, addr, testConfig())
			}
			require.NoError(t, err)
			t.Cleanup(func() { _ = m.Shutdown() })
			ctx := Background()
			_, err = m.Load(false)
			require.Error(t, err, "test requires an unformatted metadata namespace")
			const blockBytes = 4 << 20
			require.NoError(t, m.Init(&Format{Name: "omni-block-test", BlockSize: blockBytes / 1024}, false))
			_, err = m.Load(true)
			require.NoError(t, err)
			var source, target Ino
			require.Zero(t, m.Create(ctx, RootInode, "source", 0600, 0, 0, &source, &Attr{}))
			require.Zero(t, m.Create(ctx, RootInode, "target", 0600, 0, 0, &target, &Attr{}))
			physical := func(id uint64) []byte {
				t.Helper()
				switch engine := m.(type) {
				case *redisMeta:
					data, err := engine.rdb.Get(ctx, engine.physicalBlockKey(id)).Bytes()
					if err != redis.Nil {
						require.NoError(t, err)
					}
					return data
				case *kvMeta:
					data, err := engine.get(engine.physicalBlockKey(id))
					require.NoError(t, err)
					return data
				default:
					t.Fatalf("unexpected metadata engine %T", m)
					return nil
				}
			}
			var sliceID uint64
			require.Zero(t, m.NewSlice(ctx, &sliceID))
			dataSlice := Slice{Id: sliceID, Size: blockBytes + 1, Len: blockBytes + 1}
			blockIDs := []uint64{501, 723}
			base := m.getBase()
			now := time.Now()
			require.Equal(t, syscall.EINVAL, base.write(ctx, source, 0, 0, dataSlice, []uint64{501}, now))
			require.Equal(t, syscall.EINVAL, base.write(ctx, source, 0, 0, dataSlice, []uint64{501, 0}, now))
			require.Equal(t, syscall.EPERM, base.write(ctx, RootInode, 0, 0, dataSlice, blockIDs, now))
			if engine, ok := m.(*redisMeta); ok {
				chunkKey := engine.chunkKey(source, 0)
				require.NoError(t, engine.rdb.Set(ctx, chunkKey, "wrong type", 0).Err())
				require.Equal(t, syscall.EIO, base.write(ctx, source, 0, 0, dataSlice, blockIDs, now))
				require.NoError(t, engine.rdb.Del(ctx, chunkKey).Err())
			}
			require.Nil(t, physical(sliceID))
			var slices []Slice
			require.Zero(t, m.Read(ctx, source, 0, &slices))
			require.Empty(t, slices)
			require.Zero(t, base.write(ctx, source, 0, 0, dataSlice, blockIDs, now))
			expected := []byte{0, 0, 0, 0, 0, 0, 1, 245, 0, 0, 0, 0, 0, 0, 2, 211}
			require.Equal(t, expected, physical(sliceID))
			require.Zero(t, m.Read(ctx, source, 0, &slices))
			require.Equal(t, []Slice{dataSlice}, slices)
			require.Equal(t, syscall.EEXIST, base.write(ctx, source, 0, 0, dataSlice, blockIDs, now))
			stored, st := base.en.doRead(ctx, source, 0)
			require.Zero(t, st)
			require.Len(t, stored, 1)
			require.Equal(t, syscall.EEXIST, base.write(ctx, target, 0, 0, dataSlice, []uint64{990, 991}, now))
			require.Zero(t, m.Read(ctx, target, 0, &slices))
			require.Empty(t, slices)
			var copied uint64
			require.Zero(t, m.CopyFileRange(ctx, source, blockBytes, target, 0, 1, 0, &copied, nil))
			require.Equal(t, uint64(1), copied)
			require.Zero(t, m.Read(ctx, target, 0, &slices))
			require.Equal(t, []Slice{{Id: sliceID, Size: blockBytes + 1, Off: blockBytes, Len: 1}}, slices)
			require.Equal(t, expected, physical(sliceID))

			var compactedID uint64
			require.Zero(t, m.NewSlice(ctx, &compactedID))
			compacted := Slice{Id: compactedID, Size: dataSlice.Size, Len: dataSlice.Len}
			compactedBlocks := []uint64{812, 931}
			compactMap, st := marshalPhysicalBlocks(compacted, blockBytes, compactedBlocks)
			require.Zero(t, st)
			compact := func(origin []byte) syscall.Errno {
				return base.en.doCompactChunk(source, 0, origin, stored, 0, 0, compactedID, compacted.Size, nil, compactMap)
			}
			staleOrigin := marshalSlice(1, sliceID, dataSlice.Size, 0, dataSlice.Len)
			require.Equal(t, syscall.EINVAL, compact(staleOrigin))
			require.Nil(t, physical(compactedID))
			origin := marshalSlice(0, sliceID, dataSlice.Size, 0, dataSlice.Len)
			if engine, ok := m.(*redisMeta); ok {
				err := engine.rdb.Watch(ctx, func(tx *redis.Tx) error {
					require.Zero(t, compact(origin))
					_, err := tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
						pipe.HIncrBy(ctx, engine.sliceRefs(), engine.sliceKey(sliceID, dataSlice.Size), 1)
						return nil
					})
					return err
				}, engine.inodeKey(source))
				require.ErrorIs(t, err, redis.TxFailedErr, "a stale copy must not restore a replaced reference")
			} else {
				require.Zero(t, compact(origin))
			}
			require.Equal(t, syscall.EEXIST, compact(origin))
			current, st := base.en.doRead(ctx, source, 0)
			require.Zero(t, st)
			require.Equal(t, []Slice{compacted}, buildSlice(current))
			maps, st := m.ReadPhysicalBlocks(ctx, append(slices, dataSlice, compacted, Slice{Len: 1}))
			require.Zero(t, st)
			require.Equal(t, map[uint64][]uint64{sliceID: blockIDs, compactedID: compactedBlocks}, maps)
			maps, st = m.ReadPhysicalBlocks(ctx, []Slice{{Len: 1}})
			require.Zero(t, st)
			require.Empty(t, maps)
			var missingID uint64
			require.Zero(t, m.NewSlice(ctx, &missingID))
			maps, st = m.ReadPhysicalBlocks(ctx, []Slice{dataSlice, {Id: missingID, Size: 1, Len: 1}})
			require.Equal(t, syscall.EIO, st)
			require.Nil(t, maps)
			_, st = m.ReadPhysicalBlocks(ctx, []Slice{dataSlice, {Id: sliceID, Size: 1, Len: 1}})
			require.Equal(t, syscall.EIO, st)

			if engine, ok := m.(*kvMeta); ok {
				var nextID uint64
				require.Zero(t, m.NewSlice(ctx, &nextID))
				next := Slice{Id: nextID, Size: compacted.Size, Len: compacted.Len}
				nextBlocks, st := marshalPhysicalBlocks(next, blockBytes, []uint64{1001, 1002})
				require.Zero(t, st)
				origin := marshalSlice(0, compactedID, compacted.Size, 0, compacted.Len)
				compactNext := func() syscall.Errno {
					return base.en.doCompactChunk(source, 0, origin, current, 0, 0, nextID, next.Size, []byte{}, nextBlocks)
				}
				fault := &loseNextKVCommitReply{tkvClient: engine.client, armed: true}
				engine.client = fault
				defer func() { engine.client = fault.tkvClient }()
				require.Equal(t, syscall.EIO, compactNext(), "a missing map does not prove rejection after an unknown result")
				require.Nil(t, physical(nextID))
				refs, err := engine.get(engine.sliceKey(nextID, next.Size))
				require.NoError(t, err)
				require.Nil(t, refs, "do not schedule an unknown result for reclamation")
				fault.apply, fault.armed = true, true
				require.Zero(t, compactNext(), "recover a committed compaction using the written block map")
				require.Equal(t, nextBlocks, physical(nextID))
				logical, st := base.en.doRead(ctx, source, 0)
				require.Zero(t, st)
				require.Equal(t, []Slice{next}, buildSlice(logical))
			}

			format := m.GetFormat()
			format.MetaVersion = OmniBlockMapVersion
			base.setFormat(&format)
			require.Equal(t, syscall.EINVAL, m.Write(ctx, source, 0, 0, dataSlice, time.Now()))
			failDelete := true
			var deletes int
			m.OnMsg(DeleteSlice, func(args ...interface{}) error {
				t.Fatal("Omni reclamation must not fall back to string-key deletion")
				return nil
			})
			m.OnMsg(DeletePhysicalBlocks, func(args ...interface{}) error {
				deletes++
				require.Equal(t, blockIDs, args[0])
				if failDelete {
					return syscall.EIO
				}
				return nil
			})
			base.deleteSlice_(sliceID, dataSlice.Size)
			require.Zero(t, deletes, "copied file still references the physical blocks")
			require.Equal(t, expected, physical(sliceID))
			switch engine := m.(type) {
			case *redisMeta:
				require.NoError(t, engine.deleteChunk(target, 0))
			case *kvMeta:
				require.NoError(t, engine.deleteChunk(target, 0))
			}
			require.Equal(t, 1, deletes)
			pending, err := base.en.doReadPhysicalReclaim(ctx, sliceID, dataSlice.Size)
			require.NoError(t, err)
			require.Equal(t, expected, pending, "failed deletion retains both the map and its pending reference")
			if engine, ok := m.(*redisMeta); ok {
				key := engine.physicalBlockKey(sliceID)
				require.NoError(t, engine.rdb.Set(ctx, key, "", 0).Err())
				require.ErrorIs(t, base.reclaimPhysicalSlice(sliceID, dataSlice.Size), syscall.EIO)
				require.Equal(t, 1, deletes, "an invalid map must not reach the deletion callback")
				require.NoError(t, engine.rdb.Set(ctx, key, pending, 0).Err())
			}
			failDelete = false
			base.deleteSlice_(sliceID, dataSlice.Size)
			require.Equal(t, 2, deletes)
			require.Nil(t, physical(sliceID))
			require.NoError(t, base.en.doDeleteSlice(sliceID, dataSlice.Size, pending))
			base.deleteSlice_(sliceID, dataSlice.Size)
			require.Equal(t, 2, deletes, "a late worker must not attempt to delete again after finalization")
		})
	}
}
