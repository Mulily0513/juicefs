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

package gc

import (
	"context"
	"github.com/juicedata/juicefs/pkg/omnistore/journal"
	"github.com/stretchr/testify/require"
	"syscall"
	"testing"
)

type recoveryFixture struct {
	cursors, recovered, reclaimed []uint64
}

func (fixture *recoveryFixture) ListPackingUploads(_ context.Context, after uint64, _ int) ([]uint64, error) {
	fixture.cursors = append(fixture.cursors, after)
	switch after {
	case 0:
		return []uint64{2, 4}, nil
	case 4:
		return []uint64{5}, nil
	default:
		return nil, nil
	}
}

func (fixture *recoveryFixture) RecoverPackingUpload(_ context.Context, id uint64) error {
	fixture.recovered = append(fixture.recovered, id)
	if id == 2 {
		return syscall.EBUSY
	}
	return nil
}

func (fixture *recoveryFixture) ReclaimPackingAttempts(ctx context.Context, id uint64, _ int, remove func(context.Context, journal.PackingAttempt) error) error {
	fixture.reclaimed = append(fixture.reclaimed, id)
	if id == 4 {
		return remove(ctx, journal.PackingAttempt{ChunkID: 12})
	}
	return nil
}

func TestRecoverPackingSkipsActiveAndRetainsUnproven(t *testing.T) {
	fixture := &recoveryFixture{}
	retained, err := RecoverPacking(context.Background(), fixture)
	require.NoError(t, err)
	require.Equal(t, uint64(1), retained)
	require.Equal(t, []uint64{0, 4, 5}, fixture.cursors)
	require.Equal(t, []uint64{2, 4, 5}, fixture.recovered)
	require.Equal(t, []uint64{4, 5}, fixture.reclaimed)
}
