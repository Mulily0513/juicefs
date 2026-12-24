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

package cmd

import (
	"context"
	"fmt"
	_ "net/http/pprof"

	"github.com/urfave/cli/v2"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"
)

func validatePhysicalMount(c *cli.Context, format *meta.Format) error {
	if !format.IsOmniPhysical() {
		return nil
	}
	if c.Bool("writeback") {
		return fmt.Errorf("Omni physical volumes do not support writeback")
	}
	for _, option := range []string{"bucket", "storage", "storage-class", "tag", "access-key", "secret-key", "session-token"} {
		if c.IsSet(option) {
			return fmt.Errorf("cannot override --%s on an Omni physical volume", option)
		}
	}
	return nil
}

func registerOmniMetaMsg(m meta.Meta, physical chunk.PhysicalChunkStore, conf *chunk.Config) {
	m.OnMsg(meta.DeletePhysicalBlocks, func(args ...interface{}) error {
		return physical.RemovePhysicalBlocks(context.Background(), args[0].([]uint64))
	})
	m.OnMsg(meta.CompactPhysicalChunk, func(args ...interface{}) error {
		blocks, err := vfs.CompactPhysical(*conf, physical, args[0].([]meta.Slice), args[1].(uint64), args[2].(uint8), args[3].(map[uint64]meta.SliceStorage))
		if err == nil {
			*args[4].(*[]uint64) = blocks
		}
		return err
	})
}
