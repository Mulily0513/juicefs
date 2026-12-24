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

package sync

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/omnistore/bulk"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/juicedata/juicefs/pkg/utils"
)

type PackingPublisher func(context.Context, *packing.PackedChunk, []object.Object) []error

type packingSource interface {
	EnablePackingSource()
	OpenPackingSource(context.Context, object.Object) (io.ReadCloser, error)
}

type bulkPacking = bulk.Packer[object.Object]

func startBulkPacking(src object.ObjectStorage, config *Config) (*bulkPacking, error) {
	if !config.PackSmallFiles {
		return nil, nil
	}
	if !config.IgnoreExisting || config.Manager != "" || len(config.Workers) != 0 || config.Dry || config.DeleteSrc || config.DeleteSrcAfter || config.DeleteDst ||
		config.Inplace || config.Links || config.Perms || config.CheckAll || config.CheckNew || config.CheckChange || config.Update || config.ForceUpdate || config.Existing {
		return nil, errors.New("packing only supports local create-only sync with ignore-existing")
	}
	source, ok := src.(packingSource)
	if !ok || config.PublishPacked == nil {
		return nil, errors.New("packing requires a Linux local source and a native Omni v3 TiKV destination")
	}
	packer, err := bulk.New(source.OpenPackingSource, config.PublishPacked, config.AllocatePacked)
	if err == nil {
		source.EnablePackingSource()
	}
	return packer, err
}

func submitPackedTask(packer *bulkPacking, obj object.Object, finish func(error)) bool {
	file, ok := obj.(object.File)
	if packer == nil || !ok || !file.Mode().IsRegular() || obj.IsDir() || obj.IsSymlink() || obj.Size() <= 0 || obj.Size() >= int64(packing.ChunkCapacity) {
		return false
	}
	packer.Submit(obj, uint32(obj.Size()), finish)
	return true
}

func finishPackedTask(obj object.Object, err error, mgr *CheckpointManager, config *Config) {
	if errors.Is(err, utils.ErrSkipped) {
		skipped.Increment()
		skippedBytes.IncrInt64(obj.Size())
		err = nil
	} else if err != nil {
		failed.Increment()
		logger.Errorf("Failed to pack %s: %s", obj.Key(), err)
		err = fmt.Errorf("packed task failed: %v", err)
	} else {
		copied.Increment()
		copiedBytes.IncrInt64(obj.Size())
	}
	trackCheckpointCompletion(obj.Key(), err, mgr, config)
	incrHandled(1)
}
