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

package vfs

import (
	"syscall"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
)

func (s *sliceWriter) preparePending() bool {
	if s.chunk.file.w.conf.Format.IsOmniPending() && s.chunk.indx == 0 && s.off == 0 &&
		s.soff == 0 && !s.sparse && s.length <= meta.PendingMaxFileSize {
		if _, ok := s.writer.(interface{ CopyBufferedData([]byte) bool }); ok {
			s.pending = true
			return true
		}
	}
	return false
}

func (c *chunkWriter) commitPendingSlice(s *sliceWriter, ss meta.Slice) syscall.Errno {
	f := c.file
	var err syscall.Errno
	data := make([]byte, s.length)
	fallback := true
	if s.writer.(interface{ CopyBufferedData([]byte) bool }).CopyBufferedData(data) {
		err = f.w.m.WritePendingSlice(meta.Background(), f.inode, ss, data, s.lastMod)
		fallback = err == syscall.ENOTSUP
	}
	if fallback {
		s.finishPhysical()
		err = s.err
		s.pending = false
	} else {
		s.writer.Abort()
	}
	return err
}

func (c *chunkWriter) commitPhysicalSlice(s *sliceWriter, ss meta.Slice) syscall.Errno {
	f := c.file
	var err syscall.Errno
	if writer, ok := s.writer.(chunk.PhysicalWriter); ok {
		blocks, blockErr := writer.PhysicalBlocks()
		if blockErr != nil {
			logger.Warnf("cannot publish physical blocks for slice %d: %s", s.id, blockErr)
			err = syscall.EIO
		} else {
			err = f.w.m.WritePhysicalSlice(meta.Background(), f.inode, c.indx, s.off, ss, blocks, s.lastMod)
		}
	} else {
		err = syscall.EIO
	}
	return err
}
