package meta

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPackingJournalPinAndRecovery(t *testing.T) {
	for _, driver := range []string{"badger", "tikv"} {
		t.Run(driver, func(t *testing.T) {
			addr := os.Getenv("JFS_TEST_PACKING_TIKV")
			if driver == "badger" {
				addr = t.TempDir()
			} else if addr == "" {
				t.Skip("requires disposable TiKV namespace")
			}
			engine, err := newKVMeta(driver, addr, testConfig())
			require.NoError(t, err)
			m := engine.(*kvMeta)
			t.Cleanup(func() { _ = m.Shutdown() })
			_, err = m.Load(false)
			require.Error(t, err, "test requires an unformatted metadata namespace")
			format := Format{Name: "packing-journal", UUID: "packing-journal-test", BlockSize: 4096}
			if driver == "tikv" {
				format.Storage = "omnistore"
				format.Bucket = "omnistore://immutable?pool-id=7&mon=localhost:3333"
				format.MetaVersion = OmniPackingVersion
			}
			require.NoError(t, m.Init(&format, false))
			_, err = m.Load(true)
			require.NoError(t, err)
			if driver == "badger" {
				_, err := m.BeginPackingUpload(Background(), 1024)
				require.ErrorIs(t, err, syscall.ENOTSUP)
				format.MetaVersion = OmniPackingVersion
				m.setFormat(&format)
			}
			testPackingJournal(t, m)
		})
	}
}

func TestPendingSliceDurabilityAndReclaim(t *testing.T) {
	addr := os.Getenv("JFS_TEST_PENDING_TIKV")
	if addr == "" {
		t.Skip("requires disposable TiKV namespace")
	}
	engine, err := newKVMeta("tikv", addr, testConfig())
	require.NoError(t, err)
	m := engine.(*kvMeta)
	t.Cleanup(func() { _ = m.Shutdown() })
	_, err = m.Load(false)
	require.Error(t, err, "test requires an unformatted metadata namespace")
	format := Format{Name: "pending-test", UUID: "pending-test", Storage: "omnistore",
		Bucket: "omnistore://immutable?pool-id=7&mon=localhost:3333", BlockSize: 4096,
		MetaVersion: OmniPendingVersion, PendingMaxBytes: 8}
	require.NoError(t, m.Init(&format, false))
	_, err = m.Load(true)
	require.NoError(t, err)
	ctx := Background()
	makeFile := func(name string) (Ino, Slice) {
		t.Helper()
		var inode Ino
		require.Zero(t, m.Mknod(ctx, RootInode, name, TypeFile, 0600, 0, 0, "", &inode, nil))
		var id uint64
		require.Zero(t, m.NewSlice(ctx, &id))
		return inode, Slice{Id: id, Size: 5, Len: 5}
	}
	first, stored := makeFile("first")
	second, rejected := makeFile("second")
	stamp := time.Unix(12345, 654)
	lost := &packingUnknownCommitClient{tkvClient: m.client, receipt: m.pendingIndexKey(stored.Id)}
	m.client = lost
	require.Zero(t, m.WritePendingSlice(ctx, first, stored, []byte("first"), stamp))
	m.client = lost.tkvClient
	require.True(t, lost.lost)
	require.Zero(t, m.WritePendingSlice(ctx, first, stored, []byte("first"), stamp))
	require.Equal(t, syscall.ENOTSUP, m.WritePendingSlice(ctx, second, rejected, []byte("other"), stamp))
	data, err := m.get(m.pendingBytesKey())
	require.NoError(t, err)
	require.EqualValues(t, 5, parseCounter(data))
	reopened, err := newKVMeta("tikv", addr, testConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Shutdown() })
	_, err = reopened.Load(true)
	require.NoError(t, err)
	var slices []Slice
	require.Zero(t, reopened.Read(ctx, first, 0, &slices))
	require.Equal(t, []Slice{stored}, slices)
	backing, status := reopened.ReadSliceStorage(ctx, slices)
	require.Zero(t, status)
	require.Equal(t, []byte("first"), backing[stored.Id].Pending)
	require.NoError(t, m.reclaimPhysicalSlice(stored.Id, stored.Size))
	backing, status = reopened.ReadSliceStorage(ctx, slices)
	require.Zero(t, status)
	require.Equal(t, []byte("first"), backing[stored.Id].Pending, "a live reference protects TiKV data")
	require.NoError(t, m.deleteChunk(first, 0))
	require.NoError(t, m.reclaimPhysicalSlice(stored.Id, stored.Size))
	_, status = reopened.ReadSliceStorage(ctx, slices)
	require.Equal(t, syscall.EIO, status)
	require.Zero(t, m.WritePendingSlice(ctx, second, rejected, []byte("other"), stamp))
	modified, old := makeFile("modified")
	old.Size, old.Len = 3, 3
	require.Zero(t, m.WritePendingSlice(ctx, modified, old, []byte("old"), stamp))
	var appendID uint64
	require.Zero(t, m.NewSlice(ctx, &appendID))
	require.Zero(t, m.WritePhysicalSlice(ctx, modified, 0, old.Size, Slice{Id: appendID, Size: 1, Len: 1}, []uint64{333}, stamp))

	m.sid = 1
	require.NoError(t, m.setValue(m.sessionKey(m.sid), m.packInt64(time.Now().Add(time.Hour).Unix())))
	packID, err := m.BeginPackingUpload(ctx, 10)
	require.NoError(t, err)
	attempt := PackingAttempt{PoolID: 7, ChunkID: 222, PGID: 2, Epoch: 1, OSDIDs: [3]int32{1, 2, 3}}
	require.NoError(t, m.RegisterPackingAttempt(ctx, packID, attempt))
	require.NoError(t, m.AdoptPackingAttempt(ctx, packID, attempt))
	entries, next, err := m.ListPendingFiles(ctx, 0, 1)
	require.NoError(t, err)
	input := PendingFile{SliceID: rejected.Id, Inode: second, Size: rejected.Size}
	require.Equal(t, []PendingFile{input}, entries)
	require.Equal(t, rejected.Id, next)
	entries, next, err = m.ListPendingFiles(ctx, next, 1)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Equal(t, old.Id, next, "an entirely stale page must still advance the cursor")
	contents, err := m.ReadPendingFile(ctx, input)
	require.NoError(t, err)
	require.Equal(t, []byte("other"), contents)
	packed := Slice{Id: packID, Size: 10, Off: 3, Len: 5}
	stale := PendingFile{SliceID: old.Id, Inode: modified, Size: old.Size}
	_, err = m.ReadPendingFile(ctx, stale)
	require.ErrorIs(t, err, syscall.ESTALE)
	require.ErrorIs(t, m.PublishPendingFile(ctx, stale, Slice{Id: packID, Size: 10, Len: 3}), syscall.ESTALE)
	backing, status = reopened.ReadSliceStorage(ctx, []Slice{old})
	require.Zero(t, status)
	require.Equal(t, []byte("old"), backing[old.Id].Pending, "append must not lose the old slice")
	aliasReplyLost := &packingUnknownCommitClient{tkvClient: m.client, receipt: m.physicalBlockKey(input.SliceID)}
	m.client = aliasReplyLost
	require.NoError(t, m.PublishPendingFile(ctx, input, packed))
	m.client = aliasReplyLost.tkvClient
	require.True(t, aliasReplyLost.lost)
	require.NoError(t, m.PublishPendingFile(ctx, input, packed))
	slices = nil
	require.Zero(t, reopened.Read(ctx, second, 0, &slices))
	require.Equal(t, []Slice{packed}, slices)
	backing, status = reopened.ReadSliceStorage(ctx, []Slice{rejected})
	require.Zero(t, status)
	require.Equal(t, SliceStorage{Blocks: []uint64{222}, SharedSize: 10, SharedOffset: 3}, backing[rejected.Id])
	entries, next, err = m.ListPendingFiles(ctx, 0, 1)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Equal(t, old.Id, next)
	data, err = m.get(m.pendingBytesKey())
	require.NoError(t, err)
	require.EqualValues(t, 3, parseCounter(data), "only the successfully migrated payload frees capacity")
	require.NoError(t, m.ClosePackingUpload(ctx, packID))
	require.NoError(t, m.deleteChunk(second, 0))
	blocks, err := m.doReadPhysicalReclaim(ctx, packID, packed.Size)
	require.NoError(t, err)
	require.Empty(t, blocks, "the retired source mapping still protects cached readers")
	_, err = m.doCleanupDelayedSlices(ctx, time.Now().Add(2*time.Hour).Unix())
	require.NoError(t, err)
	require.NoError(t, m.reclaimPhysicalSlice(input.SliceID, input.Size))
	blocks, err = m.doReadPhysicalReclaim(ctx, packID, packed.Size)
	require.NoError(t, err)
	require.NotEmpty(t, blocks, "the physical chunk is reclaimable when its last reference is retired")
}

type packingUnknownCommitClient struct {
	tkvClient
	receipt []byte
	lost    bool
}

func (c *packingUnknownCommitClient) txn(ctx context.Context, fn func(*kvTxn) error, retry int) error {
	var publishing bool
	err := c.tkvClient.txn(ctx, func(tx *kvTxn) error {
		if err := fn(tx); err != nil {
			return err
		}
		publishing = tx.get(c.receipt) != nil
		return nil
	}, retry)
	if err == nil && publishing && !c.lost {
		c.lost = true
		return syscall.EIO
	}
	return err
}

func testPackingJournal(t *testing.T, m *kvMeta) {
	ctx := Background()
	m.sid = 1
	expires := m.packInt64(time.Now().Add(time.Hour).Unix())
	require.NoError(t, m.setValue(m.sessionKey(m.sid), expires))
	const size = 1024
	sliceID, err := m.BeginPackingUpload(ctx, size)
	require.NoError(t, err)
	attempt := PackingAttempt{PoolID: 7, ChunkID: 101, PGID: 2, Epoch: 1, OSDIDs: [3]int32{1, 2, 3}}
	leftover := attempt
	leftover.ChunkID++
	require.ErrorIs(t, m.AdoptPackingAttempt(ctx, sliceID, attempt), syscall.EINVAL)
	require.NoError(t, m.RegisterPackingAttempt(ctx, sliceID, attempt))
	require.NoError(t, m.RegisterPackingAttempt(ctx, sliceID, attempt))
	require.NoError(t, m.RegisterPackingAttempt(ctx, sliceID, leftover))
	conflicting := attempt
	conflicting.OSDIDs[2]++
	require.ErrorIs(t, m.RegisterPackingAttempt(ctx, sliceID, conflicting), syscall.EEXIST)
	require.NoError(t, m.AdoptPackingAttempt(ctx, sliceID, attempt))
	require.NoError(t, m.AdoptPackingAttempt(ctx, sliceID, attempt))
	require.ErrorIs(t, m.AdoptPackingAttempt(ctx, sliceID, leftover), syscall.EEXIST)
	ref := Slice{Id: sliceID, Size: size, Off: 73, Len: 180}
	mapping, status := m.ReadPhysicalBlocks(ctx, []Slice{ref})
	require.Zero(t, status)
	require.Equal(t, []uint64{attempt.ChunkID}, mapping[sliceID])
	blocks, err := m.doReadPhysicalReclaim(ctx, sliceID, size)
	require.NoError(t, err)
	require.Empty(t, blocks, "the pin is the implicit reference")
	require.ErrorIs(t, m.RecoverPackingUpload(ctx, sliceID), syscall.EBUSY)
	deleteFailed := func(Context, PackingAttempt) error { return syscall.EIO }
	require.ErrorIs(t, m.ReclaimPackingAttempts(ctx, sliceID, 1, deleteFailed), syscall.EBUSY)
	refCount := func(want int64) {
		t.Helper()
		data, err := m.get(m.sliceKey(sliceID, size))
		require.NoError(t, err)
		require.Equal(t, want, parseCounter(data))
	}
	refCount(0)
	stamp := time.Unix(12345, 654)
	var conflictInode Ino
	require.Zero(t, m.Mknod(ctx, RootInode, "conflict", TypeFile, 0600, 0, 0, "", &conflictInode, nil))
	_, err = m.PublishPackingFile(ctx, RootInode, "conflict", 0600, 0, stamp, ref)
	require.ErrorIs(t, err, syscall.EEXIST)
	refCount(0)
	client := &packingUnknownCommitClient{tkvClient: m.client, receipt: m.fmtKey("XPP", sliceID, RootInode, "packed")}
	m.client = client
	file, err := m.PublishPackingFile(ctx, RootInode, "packed", 0600, 0, stamp, ref)
	m.client = client.tkvClient
	require.True(t, client.lost, "the publish transaction committed but its reply was lost")
	require.NoError(t, err)
	replayed, err := m.PublishPackingFile(ctx, RootInode, "packed", 0600, 0, stamp, ref)
	require.NoError(t, err)
	require.Equal(t, file, replayed)
	var attr Attr
	require.Zero(t, m.GetAttr(ctx, file, &attr))
	require.Equal(t, uint64(ref.Len), attr.Length)
	require.Equal(t, stamp, time.Unix(attr.Mtime, int64(attr.Mtimensec)))
	var slices []Slice
	require.Zero(t, m.Read(ctx, file, 0, &slices))
	require.Equal(t, []Slice{ref}, slices)
	refCount(1)
	require.NoError(t, m.ClosePackingUpload(ctx, sliceID))
	require.NoError(t, m.ClosePackingUpload(ctx, sliceID))
	refCount(0)
	require.ErrorIs(t, m.AdoptPackingAttempt(ctx, sliceID, attempt), syscall.ESTALE)
	require.ErrorIs(t, m.RegisterPackingAttempt(ctx, sliceID, conflicting), syscall.ESTALE)
	_, err = m.PublishPackingFile(ctx, RootInode, "too-late", 0600, 0, stamp, ref)
	require.ErrorIs(t, err, syscall.ESTALE)
	require.ErrorIs(t, m.ReclaimPackingAttempts(ctx, sliceID, 1, deleteFailed), syscall.EIO)
	var removed []PackingAttempt
	remove := func(_ Context, attempt PackingAttempt) error {
		removed = append(removed, attempt)
		return nil
	}
	require.NoError(t, m.ReclaimPackingAttempts(ctx, sliceID, 1, remove))
	require.NoError(t, m.ReclaimPackingAttempts(ctx, sliceID, 1, remove))
	require.Equal(t, []PackingAttempt{leftover}, removed)
	ids, err := m.ListPackingUploads(ctx, 0, 1)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.ErrorIs(t, m.AdoptPackingAttempt(ctx, sliceID, attempt), syscall.ENOENT)
	blocks, err = m.doReadPhysicalReclaim(ctx, sliceID, size)
	require.NoError(t, err)
	require.Empty(t, blocks, "the published reference outlives the upload record")
	require.NoError(t, m.txn(ctx, func(tx *kvTxn) error {
		tx.incrBy(m.sliceKey(sliceID, size), -1)
		return nil
	}))
	blocks, err = m.doReadPhysicalReclaim(ctx, sliceID, size)
	require.NoError(t, err)
	require.NotEmpty(t, blocks)
	require.NoError(t, m.doDeleteSlice(sliceID, size, blocks))

	crashed, err := m.BeginPackingUpload(ctx, size)
	require.NoError(t, err)
	later, err := m.BeginPackingUpload(ctx, size)
	require.NoError(t, err)
	firstPage, err := m.ListPackingUploads(ctx, 0, 1)
	require.NoError(t, err)
	require.Equal(t, []uint64{crashed}, firstPage)
	secondPage, err := m.ListPackingUploads(ctx, firstPage[0], 1)
	require.NoError(t, err)
	require.Equal(t, []uint64{later}, secondPage)
	staged := attempt
	staged.ChunkID = 103
	require.NoError(t, m.RegisterPackingAttempt(ctx, crashed, staged))
	require.NoError(t, m.AdoptPackingAttempt(ctx, crashed, staged))
	require.NoError(t, m.setValue(m.sessionKey(m.sid), m.packInt64(time.Now().Add(-time.Hour).Unix())))
	require.NoError(t, m.RecoverPackingUpload(ctx, crashed))
	blocks, err = m.doReadPhysicalReclaim(ctx, crashed, size)
	require.NoError(t, err)
	require.NotEmpty(t, blocks, "owner expiry releases an unpublished pin")
	require.NoError(t, m.ReclaimPackingAttempts(ctx, crashed, 1, remove))
	require.Equal(t, []PackingAttempt{leftover}, removed, "the adopted attempt uses normal slice GC")
}
