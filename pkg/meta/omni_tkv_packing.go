package meta

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/omnistore/config"
	"github.com/juicedata/juicefs/pkg/omnistore/journal"
	"github.com/juicedata/juicefs/pkg/omnistore/layout"
)

type PackingAttempt = journal.PackingAttempt

const packingBlockBytes = config.MaxPhysicalBlockBytes

var errPendingAdmission = errors.New("slice not eligible for pending storage")

func (m *kvMeta) pendingIndexKey(sliceID uint64) []byte {
	return m.fmtKey("XPN", sliceID)
}

func (m *kvMeta) pendingBytesKey() []byte {
	return m.fmtKey("XPB")
}

type PendingFile = journal.PendingFile[Ino]

type PendingPackingJournal interface {
	PackingJournal
	ListPendingFiles(Context, uint64, int) ([]PendingFile, uint64, error)
	ReadPendingFile(Context, PendingFile) ([]byte, error)
	PublishPendingFile(Context, PendingFile, Slice) error
}

var _ PendingPackingJournal = (*kvMeta)(nil)

func validPendingFile(file PendingFile) bool {
	return file.SliceID != 0 && file.Inode.IsNormal() && file.Size > 0 && file.Size <= PendingMaxFileSize
}

func (m *kvMeta) ListPendingFiles(ctx Context, after uint64, limit int) ([]PendingFile, uint64, error) {
	if !m.getFormat().IsOmniPending() {
		return nil, 0, syscall.ENOTSUP
	}
	if limit < 1 || limit > 1024 {
		return nil, 0, syscall.EINVAL
	}
	prefix := m.fmtKey("XPN")
	start := prefix
	if after != 0 {
		start = nextKey(m.pendingIndexKey(after))
	}
	files := make([]PendingFile, 0, limit)
	var next uint64
	err := m.client.txn(ctx, func(tx *kvTxn) error {
		files = files[:0]
		next = 0
		var decodeErr error
		tx.scan(start, nextKey(prefix), false, func(key, value []byte) bool {
			if len(key) != len(prefix)+8 || len(value) != 12 {
				decodeErr = syscall.EIO
				return false
			}
			file := PendingFile{SliceID: binary.BigEndian.Uint64(key[len(prefix):]), Inode: m.decodeInode(value[:8]), Size: binary.BigEndian.Uint32(value[8:])}
			if !validPendingFile(file) {
				decodeErr = syscall.EIO
				return false
			}
			files = append(files, file)
			return len(files) < limit
		})
		if decodeErr != nil || len(files) == 0 {
			return decodeErr
		}
		if len(files) == limit {
			next = files[len(files)-1].SliceID
		}
		keys := make([][]byte, 0, 2*len(files))
		for _, file := range files {
			keys = append(keys, m.inodeKey(file.Inode), m.chunkKey(file.Inode, 0))
		}
		values := tx.gets(keys...)
		eligible := files[:0]
		for index, file := range files {
			if m.matchesPendingFile(file, values[2*index], values[2*index+1]) {
				eligible = append(eligible, file)
			}
		}
		files = eligible
		return nil
	}, 0)
	return files, next, err
}

func (m *kvMeta) matchesPendingFile(file PendingFile, inode, mapping []byte) bool {
	if len(inode) == 0 || !bytes.Equal(mapping, marshalSlice(0, file.SliceID, file.Size, 0, file.Size)) {
		return false
	}
	var attr Attr
	m.parseAttr(inode, &attr)
	return attr.Typ == TypeFile && attr.Length == uint64(file.Size)
}

func (m *kvMeta) readCurrentPending(tx *kvTxn, file PendingFile) ([]byte, error) {
	values := tx.gets(m.pendingIndexKey(file.SliceID), m.physicalBlockKey(file.SliceID), m.inodeKey(file.Inode), m.chunkKey(file.Inode, 0))
	if !bytes.Equal(values[0], m.fmtKey(file.Inode, file.Size)) || !m.matchesPendingFile(file, values[2], values[3]) {
		return nil, syscall.ESTALE
	}
	data, pending := layout.PendingPayload(values[1])
	if !pending || len(data) != int(file.Size) {
		return nil, syscall.EIO
	}
	return data, nil
}

func (m *kvMeta) ReadPendingFile(ctx Context, file PendingFile) ([]byte, error) {
	if !m.getFormat().IsOmniPending() || !validPendingFile(file) {
		return nil, syscall.EINVAL
	}
	var data []byte
	err := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		var err error
		data, err = m.readCurrentPending(tx, file)
		return err
	}, 0)
	return data, err
}

func (m *kvMeta) PublishPendingFile(ctx Context, file PendingFile, target Slice) error {
	if !m.getFormat().IsOmniPending() || !validPendingFile(file) || target.Id == file.SliceID || target.Len != file.Size ||
		target.Id == 0 || uint64(target.Off)+uint64(file.Size) > uint64(target.Size) || target.Size > packingBlockBytes {
		return syscall.EINVAL
	}
	aliasKey := m.physicalBlockKey(file.SliceID)
	alias := layout.EncodeAlias(layout.PendingAlias{SliceID: target.Id, Size: target.Size, Offset: target.Off})
	err := m.txn(ctx, func(tx *kvTxn) error {
		if bytes.Equal(tx.get(aliasKey), alias) {
			return nil
		}
		if _, err := m.readCurrentPending(tx, file); err != nil {
			return err
		}
		if err := m.addPackingReference(tx, target); err != nil {
			return err
		}
		if tx.incrBy(m.sliceKey(target.Id, target.Size), 1) <= 1 || tx.incrBy(m.pendingBytesKey(), -int64(file.Size)) < 0 {
			return syscall.EIO
		}
		inodeKey := m.inodeKey(file.Inode)
		tx.set(inodeKey, tx.get(inodeKey))
		tx.set(m.chunkKey(file.Inode, 0), marshalSlice(0, target.Id, target.Size, target.Off, target.Len))
		tx.set(aliasKey, alias)
		tx.delete(m.pendingIndexKey(file.SliceID))
		tx.set(m.delSliceKey(time.Now().Add(time.Hour).Unix(), file.SliceID), m.encodeDelayedSlice(file.SliceID, file.Size))
		return nil
	}, file.Inode)
	if err != nil {
		var committed bool
		if readErr := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
			committed = bytes.Equal(tx.get(aliasKey), alias)
			return nil
		}, 0); readErr != nil || !committed {
			return err
		}
	}
	m.of.InvalidateChunk(file.Inode, 0)
	return nil
}

func (m *kvMeta) readPackingStorage(ctx Context, ids []uint64, sizes map[uint64]uint32) (map[uint64]SliceStorage, syscall.Errno) {
	keys := make([][]byte, len(ids))
	for index, id := range ids {
		keys[index] = m.physicalBlockKey(id)
	}
	result := make(map[uint64]SliceStorage, len(ids))
	err := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		values := tx.gets(keys...)
		for index, id := range ids {
			value := values[index]
			if data, pending := layout.PendingPayload(value); pending {
				if len(data) != int(sizes[id]) || len(data) > PendingMaxFileSize {
					return syscall.EIO
				}
				result[id] = SliceStorage{Pending: data}
				continue
			}
			backing := SliceStorage{}
			count := int(1 + (sizes[id]-1)/packingBlockBytes)
			if target, ok := layout.DecodeAlias(value, sizes[id]); ok {
				value = tx.get(m.physicalBlockKey(target.SliceID))
				backing.SharedSize, backing.SharedOffset = target.Size, target.Offset
				count = 1
			}
			var status syscall.Errno
			if backing.Blocks, status = layout.DecodeBlocks(value, count); status != 0 {
				return status
			}
			result[id] = backing
		}
		return nil
	}, 0)
	if err != nil {
		return nil, errno(err)
	}
	return result, 0
}

func (m *kvMeta) doWritePending(ctx Context, inode Ino, slice Slice, data []byte, mtime time.Time, numSlices *int, delta *dirStat, attr *Attr) syscall.Errno {
	encoded := layout.EncodePending(data)
	err := m.doWriteSlice(ctx, inode, 0, 0, slice, encoded, true, mtime, numSlices, delta, attr)
	if err == nil {
		return 0
	}
	if err == errPendingAdmission {
		return syscall.ENOTSUP
	}
	if err == syscall.ENOENT || err == syscall.EDQUOT || err == syscall.EROFS {
		return errno(err)
	}
	var committed bool
	readErr := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
		values := tx.gets(m.physicalBlockKey(slice.Id), m.pendingIndexKey(slice.Id))
		committed = bytes.Equal(values[0], encoded) && bytes.Equal(values[1], m.fmtKey(inode, slice.Size))
		if _, redirected := layout.DecodeAlias(values[0], slice.Size); redirected {
			committed = true
		}
		return nil
	}, 0)
	if readErr == nil && committed {
		return 0
	}
	return syscall.EIO
}

type PackingJournal interface {
	journal.Upload[Context]
	PublishPackingFile(Context, Ino, string, uint16, uint16, time.Time, Slice) (Ino, error)
	ListPackingUploads(Context, uint64, int) ([]uint64, error)
	RecoverPackingUpload(Context, uint64) error
	ReclaimPackingAttempts(Context, uint64, int, func(Context, PackingAttempt) error) error
}

var _ PackingJournal = (*kvMeta)(nil)

func (m *kvMeta) packingEnabled() bool {
	format := m.getFormat()
	return format != nil && format.IsOmniPacking()
}

func (m *kvMeta) packingUploadKey(sliceID uint64) []byte {
	return m.fmtKey("XPU", sliceID)
}

func (m *kvMeta) packingAttemptKey(sliceID, chunkID uint64) []byte {
	return m.fmtKey("XPA", sliceID, chunkID)
}

func (m *kvMeta) readPackingUpload(tx *kvTxn, sliceID uint64) (journal.UploadRecord, error) {
	var upload journal.UploadRecord
	value := tx.get(m.packingUploadKey(sliceID))
	if value == nil {
		return upload, syscall.ENOENT
	}
	if json.Unmarshal(value, &upload) != nil || !upload.Valid() {
		return journal.UploadRecord{}, syscall.EIO
	}
	return upload, nil
}

func (m *kvMeta) setPackingUpload(tx *kvTxn, sliceID uint64, upload journal.UploadRecord) error {
	data, err := json.Marshal(upload)
	if err != nil {
		return err
	}
	tx.set(m.packingUploadKey(sliceID), data)
	return nil
}

func (m *kvMeta) requirePackingOwner(tx *kvTxn, owner uint64) error {
	if owner == 0 || owner != m.sid {
		return syscall.EPERM
	}
	value := tx.get(m.sessionKey(owner))
	if len(value) != 8 || m.parseInt64(value) <= time.Now().Unix() {
		return syscall.ESTALE
	}
	return nil
}

func (m *kvMeta) BeginPackingUpload(ctx Context, size uint32) (uint64, error) {
	if !m.packingEnabled() {
		return 0, syscall.ENOTSUP
	}
	if size == 0 || size > packingBlockBytes {
		return 0, syscall.EINVAL
	}
	var id uint64
	if st := m.NewSlice(ctx, &id); st != 0 {
		return 0, st
	}
	err := m.txn(ctx, func(tx *kvTxn) error {
		if err := m.requirePackingOwner(tx, m.sid); err != nil {
			return err
		}
		return m.setPackingUpload(tx, id, journal.UploadRecord{Owner: m.sid, Size: size})
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

func (m *kvMeta) RegisterPackingAttempt(ctx Context, sliceID uint64, attempt PackingAttempt) error {
	if !m.packingEnabled() {
		return syscall.ENOTSUP
	}
	if !attempt.Valid() {
		return syscall.EINVAL
	}
	data, err := json.Marshal(attempt)
	if err != nil {
		return err
	}
	return m.txn(ctx, func(tx *kvTxn) error {
		upload, err := m.readPackingUpload(tx, sliceID)
		if err != nil {
			return err
		}
		if upload.Closed || upload.Chosen != 0 {
			return syscall.ESTALE
		}
		if err := m.requirePackingOwner(tx, upload.Owner); err != nil {
			return err
		}
		key := m.packingAttemptKey(sliceID, attempt.ChunkID)
		if old := tx.get(key); old != nil {
			var existing PackingAttempt
			if json.Unmarshal(old, &existing) != nil || existing != attempt {
				return syscall.EEXIST
			}
			return nil
		}
		if err := m.setPackingUpload(tx, sliceID, upload); err != nil {
			return err
		}
		tx.set(key, data)
		return nil
	})
}

func (m *kvMeta) AdoptPackingAttempt(ctx Context, sliceID uint64, attempt PackingAttempt) error {
	if !m.packingEnabled() {
		return syscall.ENOTSUP
	}
	if !attempt.Valid() {
		return syscall.EINVAL
	}
	return m.txn(ctx, func(tx *kvTxn) error {
		upload, err := m.readPackingUpload(tx, sliceID)
		if err != nil {
			return err
		}
		if upload.Closed {
			return syscall.ESTALE
		}
		if err := m.requirePackingOwner(tx, upload.Owner); err != nil {
			return err
		}
		if upload.Chosen == attempt.ChunkID {
			return nil
		}
		if upload.Chosen != 0 {
			return syscall.EEXIST
		}
		journalKey := m.packingAttemptKey(sliceID, attempt.ChunkID)
		var registered PackingAttempt
		if data := tx.get(journalKey); data == nil || json.Unmarshal(data, &registered) != nil || registered != attempt {
			return syscall.EINVAL
		}
		blocks, st := marshalPhysicalBlocks(Slice{Id: sliceID, Size: upload.Size, Len: upload.Size}, packingBlockBytes, []uint64{attempt.ChunkID})
		if st != 0 {
			return st
		}
		blockKey, refKey := m.physicalBlockKey(sliceID), m.sliceKey(sliceID, upload.Size)
		if tx.get(blockKey) != nil || tx.get(refKey) != nil {
			return syscall.EEXIST
		}
		upload.Chosen = attempt.ChunkID
		if err := m.setPackingUpload(tx, sliceID, upload); err != nil {
			return err
		}
		tx.set(blockKey, blocks)
		tx.set(refKey, packCounter(0))
		tx.delete(journalKey)
		return nil
	})
}

func (m *kvMeta) addPackingReference(tx *kvTxn, slice Slice) error {
	upload, err := m.readPackingUpload(tx, slice.Id)
	if err != nil {
		return err
	}
	if upload.Closed || upload.Chosen == 0 {
		return syscall.ESTALE
	}
	if err := m.requirePackingOwner(tx, upload.Owner); err != nil {
		return err
	}
	if slice.Size != upload.Size || slice.Len == 0 || uint64(slice.Off)+uint64(slice.Len) > uint64(slice.Size) {
		return syscall.EINVAL
	}
	tx.incrBy(m.sliceKey(slice.Id, slice.Size), 1)
	return nil
}

func (m *kvMeta) PublishPackingFile(ctx Context, parent Ino, name string, mode, cumask uint16, mtime time.Time, slice Slice) (Ino, error) {
	if !m.packingEnabled() {
		return 0, syscall.ENOTSUP
	}
	if parent.IsTrash() || (parent == RootInode && name == TrashName) {
		return 0, syscall.EPERM
	}
	if name == "." || name == ".." {
		return 0, syscall.EEXIST
	}
	if st := checkInodeName(name); st != 0 {
		return 0, st
	}
	parent = m.checkRoot(parent)
	ino, err := m.nextInode()
	if err != nil {
		return 0, err
	}
	var attr Attr
	var committed Ino
	var created bool
	space := align4K(uint64(slice.Len))
	val := marshalSlice(0, slice.Id, slice.Size, slice.Off, slice.Len)
	receiptKey := m.fmtKey("XPP", slice.Id, parent, name)
	receiptValue := append(m.fmtKey(ino), val...)
	err = m.txn(ctx, func(tx *kvTxn) error {
		created = false
		committed = 0
		if receipt := tx.get(receiptKey); receipt != nil {
			if len(receipt) != 8+sliceBytes {
				return syscall.EIO
			}
			if !bytes.Equal(receipt[8:], val) {
				return syscall.EEXIST
			}
			committed = m.decodeInode(receipt[:8])
			return nil
		}
		if err := m.addPackingReference(tx, slice); err != nil {
			return err
		}
		if st := m.checkQuota(ctx, space, 1, ctx.Uid(), 0, parent); st != 0 {
			return st
		}
		attr = Attr{
			Typ: TypeFile, Uid: ctx.Uid(), Gid: ctx.Gid(), Nlink: 1,
			Length: uint64(slice.Len), Parent: parent, Full: true,
		}
		creating := ino
		if err := m.createNodeTxn(ctx, parent, name, TypeFile, mode, cumask, "", &creating, &attr, space)(tx); err != nil {
			return err
		}
		if !mtime.IsZero() {
			attr.Mtime = mtime.Unix()
			attr.Mtimensec = uint32(mtime.Nanosecond())
			tx.set(m.inodeKey(ino), m.marshal(&attr))
		}
		tx.set(m.chunkKey(ino, 0), val)
		tx.set(receiptKey, receiptValue)
		committed = ino
		created = true
		return nil
	}, parent)
	if err != nil && created {
		var received []byte
		checkErr := m.client.simpleTxn(ctx, func(tx *kvTxn) error {
			received = tx.get(receiptKey)
			return nil
		}, 0)
		if checkErr == nil && bytes.Equal(received, receiptValue) {
			err = nil
		}
	}
	if err != nil {
		return 0, err
	}
	if created {
		m.en.updateStats(space, 1)
		m.updateDirStat(ctx, parent, int64(slice.Len), space, 1)
		m.updateDirQuota(ctx, parent, space, 1)
		m.updateUserGroupStat(ctx, attr.Uid, attr.Gid, space, 1)
	}
	return committed, nil
}

func (m *kvMeta) ClosePackingUpload(ctx Context, sliceID uint64) error {
	return m.closePackingUpload(ctx, sliceID, false)
}

func (m *kvMeta) ListPackingUploads(ctx Context, after uint64, limit int) ([]uint64, error) {
	if !m.packingEnabled() {
		return nil, syscall.ENOTSUP
	}
	if limit < 1 || limit > 1024 {
		return nil, syscall.EINVAL
	}
	prefix := m.fmtKey("XPU")
	start := prefix
	if after != 0 {
		start = nextKey(m.packingUploadKey(after))
	}
	ids := make([]uint64, 0, limit)
	err := m.client.txn(ctx, func(tx *kvTxn) error {
		var decodeErr error
		tx.scan(start, nextKey(prefix), true, func(key, _ []byte) bool {
			if len(key) != len(prefix)+8 {
				decodeErr = syscall.EIO
				return false
			}
			ids = append(ids, binary.BigEndian.Uint64(key[len(prefix):]))
			return len(ids) < limit
		})
		return decodeErr
	}, 0)
	return ids, err
}

func (m *kvMeta) RecoverPackingUpload(ctx Context, sliceID uint64) error {
	return m.closePackingUpload(ctx, sliceID, true)
}

func (m *kvMeta) closePackingUpload(ctx Context, sliceID uint64, expired bool) error {
	if !m.packingEnabled() {
		return syscall.ENOTSUP
	}
	return m.txn(ctx, func(tx *kvTxn) error {
		upload, err := m.readPackingUpload(tx, sliceID)
		if err == syscall.ENOENT {
			return nil
		}
		if err != nil || upload.Closed {
			return err
		}
		if expired {
			value := tx.get(m.sessionKey(upload.Owner))
			if len(value) != 0 && len(value) != 8 {
				return syscall.EIO
			}
			if len(value) == 8 && m.parseInt64(value) > time.Now().Unix() {
				return syscall.EBUSY
			}
		} else if err := m.requirePackingOwner(tx, upload.Owner); err != nil {
			return err
		}
		upload.Closed = true
		if upload.Chosen != 0 {
			tx.incrBy(m.sliceKey(sliceID, upload.Size), -1)
		}
		return m.setPackingUpload(tx, sliceID, upload)
	})
}

func (m *kvMeta) ReclaimPackingAttempts(ctx Context, sliceID uint64, limit int, remove func(Context, PackingAttempt) error) error {
	if !m.packingEnabled() {
		return syscall.ENOTSUP
	}
	if limit < 1 || limit > 1024 || remove == nil {
		return syscall.EINVAL
	}
	prefix := m.fmtKey("XPA", sliceID)
	attempts := make([]PackingAttempt, 0, limit)
	if err := m.client.txn(ctx, func(tx *kvTxn) error {
		upload, err := m.readPackingUpload(tx, sliceID)
		if err == syscall.ENOENT {
			return nil
		}
		if err != nil {
			return err
		}
		if !upload.Closed {
			return syscall.EBUSY
		}
		var decodeErr error
		tx.scan(prefix, nextKey(prefix), false, func(key, value []byte) bool {
			var attempt PackingAttempt
			if json.Unmarshal(value, &attempt) != nil || !attempt.Valid() || attempt.ChunkID == upload.Chosen || string(key) != string(m.packingAttemptKey(sliceID, attempt.ChunkID)) {
				decodeErr = syscall.EIO
				return false
			}
			attempts = append(attempts, attempt)
			return len(attempts) < limit
		})
		return decodeErr
	}, 0); err != nil {
		return err
	}
	for _, attempt := range attempts {
		if err := remove(ctx, attempt); err != nil {
			return err
		}
		if err := m.txn(ctx, func(tx *kvTxn) error {
			tx.delete(m.packingAttemptKey(sliceID, attempt.ChunkID))
			return nil
		}); err != nil {
			return err
		}
	}
	receiptPrefix := m.fmtKey("XPP", sliceID)
	return m.txn(ctx, func(tx *kvTxn) error {
		upload, err := m.readPackingUpload(tx, sliceID)
		if err == syscall.ENOENT {
			return nil
		}
		if err != nil {
			return err
		}
		if !upload.Closed {
			return syscall.EBUSY
		}
		receipts := make([][]byte, 0, limit)
		tx.scan(receiptPrefix, nextKey(receiptPrefix), true, func(key, _ []byte) bool {
			receipts = append(receipts, append([]byte(nil), key...))
			return len(receipts) < limit
		})
		for _, key := range receipts {
			tx.delete(key)
		}
		if len(receipts) < limit && !tx.exist(prefix) {
			tx.delete(m.packingUploadKey(sliceID))
		}
		return nil
	})
}
