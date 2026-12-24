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

package cmd

import (
	"sync"
	"time"

	omnigc "github.com/juicedata/juicefs/pkg/omnistore/gc"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/pkg/errors"

	"github.com/urfave/cli/v2"
)

func gcOmniPhysical(ctx *cli.Context, m meta.Meta, format *meta.Format) error {
	if ctx.String("external-sort-dir") != "" {
		return errors.New("Omni physical GC does not enumerate objects and does not support external sort")
	}
	deletePending, compact := ctx.Bool("delete"), ctx.Bool("compact")
	threads := ctx.Int("threads")
	if (deletePending || compact) && threads <= 0 {
		return errors.New("threads must be greater than zero to delete or compact")
	}
	c := meta.WrapContext(ctx.Context)
	edge := time.Now().Add(-time.Duration(format.TrashDays) * 24 * time.Hour)
	var firstError error
	var errorMu sync.Mutex
	if deletePending || compact {
		conf := getDefaultChunkConf(format)
		conf.CacheDir = "memory"
		store, _, closeStore, err := openVolumeData(ctx, format, m, conf, nil)
		if err != nil {
			return err
		}
		defer closeStore()
		registerMetaMsg(m, store, conf)
		physical := store.(chunk.PhysicalChunkStore)
		m.OnMsg(meta.DeletePhysicalBlocks, func(args ...interface{}) error {
			err := physical.RemovePhysicalBlocks(ctx.Context, args[0].([]uint64))
			if err != nil {
				errorMu.Lock()
				if firstError == nil {
					firstError = err
				}
				errorMu.Unlock()
			}
			return err
		})
		if err := m.NewSession(false); err != nil {
			return err
		}
		defer m.CloseSession() //nolint:errcheck
		defer m.WaitDeleteSlices()
	}

	if deletePending {
		if err := recoverOmniPacking(c, m); err != nil {
			return err
		}
		if errno := m.CleanupTrashBefore(c, edge, nil, nil); errno != 0 {
			return errors.Wrap(errno, "clean trash")
		}
		m.CleanupDetachedNodesBefore(c, time.Now().Add(-24*time.Hour), func() {})
	}
	if compact {
		progress := utils.NewProgress(false)
		bar := progress.AddCountBar("Compacted chunks", 0)
		errno := m.CompactAll(c, threads, bar)
		bar.Done()
		progress.Done()
		if errno != 0 {
			return errors.Wrap(errno, "compact Omni chunks")
		}
	}
	var trashSlices, pendingSlices, pendingFiles uint64
	if err := m.ScanDeletedObject(c,
		func(slices []meta.Slice, ts int64) (bool, error) {
			trashSlices += uint64(len(slices))
			return deletePending && ts < edge.Unix(), nil
		},
		func(uint64, uint32) (bool, error) { pendingSlices++; return false, nil }, nil,
		func(meta.Ino, uint64, int64) (bool, error) { pendingFiles++; return deletePending, nil },
	); err != nil {
		return errors.Wrap(err, "scan Omni deletion metadata")
	}
	if deletePending {
		if errno := m.CleanupSlices(c); errno != 0 {
			return errors.Wrap(errno, "clean pending Omni slices")
		}
	}
	m.WaitDeleteSlices()
	errorMu.Lock()
	deleteError := firstError
	errorMu.Unlock()
	if deleteError != nil {
		return errors.Wrap(deleteError, "delete Omni blocks; unreclaimed slice mappings are retained")
	}
	logger.Infof("Omni metadata scan: %d trash slices, %d pending slices, %d pending files; pool orphan chunks not scanned",
		trashSlices, pendingSlices, pendingFiles)
	return nil
}

func recoverOmniPacking(ctx meta.Context, m meta.Meta) error {
	if format := m.GetFormat(); !format.IsOmniPacking() {
		return nil
	}
	journal, ok := m.(meta.PackingJournal)
	if !ok {
		return errors.New("missing Omni packing journal")
	}
	count, err := omnigc.RecoverPacking(ctx, journal)
	if err != nil {
		return err
	}
	if count != 0 {
		logger.Warnf("Retained unproven Omni write attempts in %d packing uploads", count)
	}
	return nil
}
