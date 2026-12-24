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

package source

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func Open(source, key string, expected os.FileInfo) (io.ReadCloser, error) {
	changed := fmt.Errorf("source changed since listing: %q", key)
	fd, err := unix.Open(source, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), source)
	actual, err := file.Stat()
	if err != nil || !samePackingSource(expected, actual) {
		_ = file.Close()
		return nil, errors.Join(err, changed)
	}
	return &packingSourceReader{File: file, expected: expected}, nil
}

func samePackingSource(expected, actual os.FileInfo) bool {
	return actual.Mode().IsRegular() && os.SameFile(expected, actual) && expected.Size() == actual.Size() &&
		expected.ModTime().Equal(actual.ModTime()) && expected.Sys().(*syscall.Stat_t).Ctim == actual.Sys().(*syscall.Stat_t).Ctim
}

type packingSourceReader struct {
	*os.File
	expected os.FileInfo
}

func (reader *packingSourceReader) Close() error {
	actual, fileErr := reader.Stat()
	entry, pathErr := os.Lstat(reader.Name())
	if fileErr == nil && pathErr == nil && (!samePackingSource(reader.expected, actual) || !samePackingSource(reader.expected, entry)) {
		fileErr = fmt.Errorf("source changed during read: %q", reader.Name())
	}
	return errors.Join(fileErr, pathErr, reader.File.Close())
}
