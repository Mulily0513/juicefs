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

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	omniclient "github.com/juicedata/juicefs/pkg/omnistore/client"
	"github.com/juicedata/juicefs/pkg/omnistore/storage"
	"github.com/prometheus/client_golang/prometheus"
)

func openOmniVolume(format *meta.Format, conf *chunk.Config, registerer prometheus.Registerer) (chunk.PhysicalChunkStore, *storage.Store, func(), error) {
	client, pool, err := omniclient.Open(format.Bucket, registerer)
	if err != nil {
		return nil, nil, nil, err
	}
	native, err := storage.New(client, pool)
	if err != nil {
		_ = client.Close()
		return nil, nil, nil, err
	}
	if err := native.RegisterMetrics(registerer); err != nil {
		_ = client.Close()
		return nil, nil, nil, err
	}
	store, err := chunk.NewOmniChunkStore(native, format.UUID, *conf, registerer)
	if err != nil {
		_ = client.Close()
		return nil, nil, nil, err
	}
	logger.Infof("Data use Omni physical chunks (pool %d)", pool)
	return store, native, func() { _ = client.Close() }, nil
}

func rebindPackingContext(ctx context.Context, source meta.Context) meta.Context {
	return meta.WrapWithoutCancel(ctx, source.Pid(), source.Uid(), source.Gids())
}
