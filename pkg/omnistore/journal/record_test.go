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

package journal

import (
	"encoding/json"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestUploadRecordWireCompatibility(t *testing.T) {
	const encoded = `{"Owner":7,"Size":16,"Chosen":9,"Closed":true}`
	var upload UploadRecord
	require.NoError(t, json.Unmarshal([]byte(encoded), &upload))
	require.Equal(t, UploadRecord{Owner: 7, Size: 16, Chosen: 9, Closed: true}, upload)
	require.True(t, upload.Valid())
	data, err := json.Marshal(upload)
	require.NoError(t, err)
	require.Equal(t, encoded, string(data))
}
