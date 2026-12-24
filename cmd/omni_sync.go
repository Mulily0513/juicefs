/*
 * JuiceFS, Copyright 2018 Juicedata, Inc.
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
	"runtime"
	"strings"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/juicedata/juicefs/pkg/sync"
	"github.com/urfave/cli/v2"
)

func createPackedSyncStorage(endpoint, path string, conf *sync.Config) (object.ObjectStorage, error) {
	store, err := newJFSWithPacking(endpoint, true, conf.Registerer)
	if err == nil {
		target := store.(*juiceFS)
		conf.AllocatePacked = target.packedWriter.Allocate
		prefix := strings.TrimPrefix(path, "/")
		conf.PublishPacked = func(ctx context.Context, packed *packing.PackedChunk, files []object.Object) []error {
			return target.publishPacked(ctx, prefix, packed, files)
		}
		if conf.EnableCheckpoint {
			maintenance := *target
			maintenance.packedWriter = nil
			maintenance.packingJournal = nil
			conf.CheckpointStorage = &maintenance
			if prefix != "" {
				conf.CheckpointStorage = object.WithPrefix(&maintenance, prefix)
			}
		}
	}
	return store, err
}

func validatePackedSync(c *cli.Context, config *sync.Config, srcURL, dstURL string) error {
	if config.PackSmallFiles {
		if runtime.GOOS != "linux" || (!strings.HasPrefix(srcURL, "file://") && !isFilePath(srcURL)) || !strings.HasPrefix(dstURL, "jfs://") {
			return fmt.Errorf("--pack-small-files requires a Linux local source and a jfs:// destination")
		}
		if !config.IgnoreExisting {
			return fmt.Errorf("--pack-small-files requires --ignore-existing")
		}
		for _, flag := range []string{"update", "force-update", "existing", "inplace", "delete-src", "delete-src-after", "delete-dst", "links", "perms", "check-all", "check-new", "check-change", "dry", "worker", "manager", "bwlimit", "traffic-control-url", "encrypt-rsa-key", "decrypt-rsa-key", "storage-class"} {
			if c.IsSet(flag) {
				return fmt.Errorf("--pack-small-files does not support --%s", flag)
			}
		}
	}
	return nil
}
