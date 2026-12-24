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

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/omnistore/packing"
	"github.com/juicedata/juicefs/pkg/omnistore/pending"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/urfave/cli/v2"
)

func cmdPackPending() *cli.Command {
	return &cli.Command{
		Name:      "pack-pending",
		Usage:     "drain eligible files from Omni Pending storage into shared chunks",
		ArgsUsage: "META-URL",
		Action:    packPending,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "metrics", Value: "127.0.0.1:0", Usage: "address to export metrics"},
		},
	}
}

func packPending(command *cli.Context) error {
	if command.Args().Len() != 1 {
		return fmt.Errorf("usage: juicefs pack-pending META-URL")
	}
	client := meta.NewClient(command.Args().First(), meta.DefaultConf())
	defer client.Shutdown()
	format, err := client.Load(true)
	if err != nil {
		return err
	}
	journal, ok := client.(meta.PendingPackingJournal)
	if !format.IsOmniPending() || !ok {
		return fmt.Errorf("pack-pending requires a TiKV + Omni volume with Pending enabled")
	}
	conf := getDefaultChunkConf(format)
	var registry *prometheus.Registry
	var registerer prometheus.Registerer
	if command.IsSet("metrics") {
		registry = prometheus.NewRegistry()
		registerer = prometheus.WrapRegistererWithPrefix("juicefs_", registry)
	}
	store, native, closeData, err := openOmniVolume(format, conf, registerer)
	if err != nil {
		return err
	}
	defer closeData()
	writer, err := storage.NewPackedChunkWriter(native, journal, conf.BlockSize, rebindPackingContext)
	if err != nil {
		return err
	}
	registerMetaMsg(client, store, conf)
	if err := client.NewSession(true); err != nil {
		return err
	}
	defer client.CloseSession()
	if registry != nil {
		exposeMetrics(command, registerer, registry)
	}
	base := meta.Background()
	wrap := func(ctx context.Context) meta.Context { return rebindPackingContext(ctx, base) }
	return pending.Run(command.Context, journal, writer, wrap, func(ctx meta.Context, file meta.PendingFile, ref storage.PackedSlice, entry packing.PackedEntry) error {
		return journal.PublishPendingFile(ctx, file, meta.Slice{Id: ref.Id, Size: ref.Size, Off: entry.Offset, Len: entry.Length})
	}, func(migrated, stale, failed uint64) {
		logger.Infof("Pending packing: migrated=%d, stale=%d, failed=%d", migrated, stale, failed)
	})
}
