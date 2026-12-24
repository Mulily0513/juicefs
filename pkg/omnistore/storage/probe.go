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

package storage

import (
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	_ "net/http/pprof"
	"time"

	omniclient "github.com/juicedata/juicefs/pkg/omnistore/client"
)

func Probe(ctx context.Context, endpoint string) error {
	client, pool, err := omniclient.Open(endpoint, nil)
	if err != nil {
		return err
	}
	defer client.Close()
	data := []byte("juicefs-omni-physical-probe")
	request, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ref, err := client.PutChunk(request, pool, data)
	if err != nil {
		return fmt.Errorf("Omni probe write: %w", err)
	}
	got := make([]byte, len(data))
	n, readErr := client.ReadAt(request, ref, 0, got)
	if readErr == nil && (n != len(data) || !bytes.Equal(data, got)) {
		readErr = fmt.Errorf("Omni probe read did not return written bytes")
	}
	cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
	defer done()
	return stderrors.Join(readErr, client.DeleteChunk(cleanup, ref))
}
