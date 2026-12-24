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
	"fmt"
	_ "net/http/pprof"
	"os"
	"strings"

	omniconfig "github.com/juicedata/juicefs/pkg/omnistore/config"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/urfave/cli/v2"
)

func omniPendingCapacity(c *cli.Context) (uint64, error) {
	var pendingMaxBytes uint64
	if c.IsSet("omni-pending-max-bytes") {
		if !c.Bool("omni-packing") {
			return 0, fmt.Errorf("--omni-pending-max-bytes requires --omni-packing")
		}
		pendingMaxBytes = utils.ParseBytes(c, "omni-pending-max-bytes", 'B')
		if pendingMaxBytes == 0 || pendingMaxBytes > omniconfig.MaxPendingCapacity {
			return 0, fmt.Errorf("--omni-pending-max-bytes must be a positive capacity")
		}
	}
	return pendingMaxBytes, nil
}

func checkExistingOmniFormat(c *cli.Context, format *meta.Format) error {
	if c.IsSet("omni-pending-max-bytes") {
		return fmt.Errorf("--omni-pending-max-bytes requires a new volume")
	}
	if c.Bool("omni-packing") && !format.IsOmniPacking() {
		return fmt.Errorf("--omni-packing cannot change an existing volume's layout; create a new volume")
	}
	if strings.EqualFold(format.Storage, "omnistore") && !format.IsOmniPhysical() {
		return fmt.Errorf("legacy Omni volumes cannot be reformatted in place; create a new volume")
	}
	return nil
}

func formatOmniVolume(c *cli.Context, m meta.Meta, format *meta.Format, create bool, pendingMaxBytes uint64) (bool, error) {
	if c.Bool("omni-packing") && !strings.EqualFold(format.Storage, "omnistore") {
		return true, fmt.Errorf("--omni-packing requires --storage omnistore")
	}
	if !strings.EqualFold(format.Storage, "omnistore") {
		return false, nil
	}
	if create {
		format.Storage = "omnistore"
		format.MetaVersion = meta.OmniBlockMapVersion
		if c.Bool("omni-packing") {
			format.MetaVersion = meta.OmniPackingVersion
		}
		if pendingMaxBytes > 0 {
			format.MetaVersion = meta.OmniPendingVersion
			format.PendingMaxBytes = pendingMaxBytes
		}
		if !c.IsSet("encrypt-algo") && format.EncryptKey == "" {
			format.EncryptAlgo = ""
		}
	} else if !format.IsOmniPhysical() {
		return true, fmt.Errorf("cannot convert an existing volume into an Omni physical volume")
	}
	if err := format.ValidateOmniPhysical(m.Name()); err != nil {
		return true, err
	}
	if create && os.Getenv("JFS_NO_CHECK_OBJECT_STORAGE") == "" {
		if err := storage.Probe(c.Context, format.Bucket); err != nil {
			return true, fmt.Errorf("Omni storage check: %w", err)
		}
	}
	return true, m.Init(format, c.Bool("force"))
}
