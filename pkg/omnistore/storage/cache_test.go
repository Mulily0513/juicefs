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
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPhysicalCacheNamesRemainStable(t *testing.T) {
	store := Store{poolID: 7}
	require.Equal(t, "omni-v2-dm9sdW1l-7", store.CacheNamespace("volume"))
	require.Equal(t, "chunks/1/1234/1234567_0_4096", CacheKey(1234567, 4096, false))
	require.Equal(t, "chunks/87/1/1234567_0_4096", CacheKey(1234567, 4096, true))
}
