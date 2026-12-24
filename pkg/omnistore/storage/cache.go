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
	"encoding/base64"
	"fmt"
)

func (store *Store) CacheNamespace(volume string) string {
	return fmt.Sprintf("omni-v2-%s-%d", base64.RawURLEncoding.EncodeToString([]byte(volume)), store.poolID)
}

func CacheKey(id uint64, size int, hashPrefix bool) string {
	if hashPrefix {
		return fmt.Sprintf("chunks/%02X/%d/%d_0_%d", id%256, id/1000000, id, size)
	}
	return fmt.Sprintf("chunks/%d/%d/%d_0_%d", id/1000000, id/1000, id, size)
}
