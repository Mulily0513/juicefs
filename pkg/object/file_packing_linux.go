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

package object

import (
	"context"
	"fmt"
	"io"
	"os"

	packsource "github.com/juicedata/juicefs/pkg/omnistore/bulk/source"
)

func (d *filestore) EnablePackingSource() { d.packingSource = true }

func (d *filestore) OpenPackingSource(ctx context.Context, obj Object) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	source, err := d.path(obj.Key())
	if err != nil {
		return nil, err
	}
	var expected os.FileInfo
	if listed, ok := obj.(*packingSourceFile); ok {
		expected = listed.info
	} else {
		expected, err = os.Lstat(source)
		if err != nil {
			return nil, err
		}
	}
	changed := fmt.Errorf("source changed since listing: %q", obj.Key())
	if !expected.Mode().IsRegular() || expected.Size() != obj.Size() || !expected.ModTime().Equal(obj.Mtime()) {
		return nil, changed
	}
	return packsource.Open(source, obj.Key(), expected)
}
