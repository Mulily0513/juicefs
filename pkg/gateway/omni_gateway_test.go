/*
 * JuiceFS, Copyright 2024 Juicedata, Inc.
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

package gateway

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"

	minio "github.com/minio/minio/cmd"
)

func TestOmniStoreGatewayDataAgainstCluster(t *testing.T) {
	endpoint := os.Getenv("OMNISTORE_JUICEFS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set OMNISTORE_JUICEFS_ENDPOINT to run against a live OmniStore cluster")
	}
	t.Setenv("OMNISTORE_JUICEFS_GATEWAY_TEST", "1")

	jfsObj, jfs, bucket := newTestGateway(t, Config{})
	f, eno := jfs.Create(mctx, jfsObj.path(bucket, "gateway-object"), 0666, 022)
	if eno != 0 {
		t.Fatalf("create object: %s", eno)
	}
	payload := make([]byte, 1<<20+97)
	for i := range payload {
		payload[i] = byte((i * 37) % 251)
	}
	if n, eno := f.Write(mctx, payload); eno != 0 || n != len(payload) {
		t.Fatalf("write object: n=%d err=%s", n, eno)
	}
	if eno := f.Fsync(mctx); eno != 0 {
		t.Fatalf("fsync object: %s", eno)
	}
	if eno := f.Close(mctx); eno != 0 {
		t.Fatalf("close object: %s", eno)
	}

	info, err := jfsObj.GetObjectInfo(context.Background(), bucket, "gateway-object", minio.ObjectOptions{})
	if err != nil || info.Size != int64(len(payload)) {
		t.Fatalf("gateway head: size=%d err=%v", info.Size, err)
	}
	rangeSpec := &minio.HTTPRangeSpec{Start: 1<<20 - 11, End: 1<<20 + 20}
	reader, err := jfsObj.GetObjectNInfo(context.Background(), bucket, "gateway-object", rangeSpec, nil, 0, minio.ObjectOptions{})
	if err != nil {
		t.Fatalf("gateway range get: %s", err)
	}
	got, err := io.ReadAll(reader)
	reader.Close()
	if err != nil {
		t.Fatalf("gateway range read: %s", err)
	}
	if !bytes.Equal(got, payload[1<<20-11:1<<20+21]) {
		t.Fatalf("gateway range data mismatch: got %d bytes", len(got))
	}
}
