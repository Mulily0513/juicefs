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
	"syscall"

	"github.com/juicedata/juicefs/pkg/omnistore/journal"
	"github.com/pkg/errors"
)

type RecoveryJournal[C context.Context] interface {
	ListPackingUploads(C, uint64, int) ([]uint64, error)
	RecoverPackingUpload(C, uint64) error
	ReclaimPackingAttempts(C, uint64, int, func(C, journal.PackingAttempt) error) error
}

func RecoverPacking[C context.Context](ctx C, uploads RecoveryJournal[C]) (uint64, error) {
	retained := errors.New("write attempt ownership is unproven")
	var count, cursor uint64
	for {
		if err := ctx.Err(); err != nil {
			return count, err
		}
		ids, err := uploads.ListPackingUploads(ctx, cursor, 64)
		if err != nil {
			return count, errors.Wrap(err, "list Omni packing uploads")
		}
		if len(ids) == 0 {
			break
		}
		for _, id := range ids {
			cursor = id
			if err := uploads.RecoverPackingUpload(ctx, id); err != nil {
				if err == syscall.EBUSY {
					continue
				}
				return count, errors.Wrapf(err, "recover Omni packing upload %d", id)
			}
			if err := uploads.ReclaimPackingAttempts(ctx, id, 64, func(C, journal.PackingAttempt) error { return retained }); err != nil {
				if err != retained {
					return count, errors.Wrapf(err, "clean Omni packing upload %d", id)
				}
				count++
			}
		}
	}
	return count, nil
}
