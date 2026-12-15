package blockbucket

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestVersionManager(t *testing.T) *VersionManager {
	t.Helper()
	vm, err := NewVersionManager(filepath.Join(t.TempDir(), "versions.db"))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, vm.Close())
	})
	return vm
}

func TestVersionManagerCreateUpdateDelete(t *testing.T) {
	vm := newTestVersionManager(t)

	// Create
	v1, err := vm.Create("world/r.0.0.mca", "hash-1", 100)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), v1.Seq)
	assert.Equal(t, ObjectId("world/r.0.0.mca"), v1.ObjectId)
	assert.Equal(t, OperationCreate, v1.Operation)
	assert.Equal(t, "hash-1", v1.Hash)
	assert.Equal(t, int64(100), v1.Size)
	assert.False(t, v1.CreatedAt.IsZero())

	// Update
	v2, err := vm.Update("world/r.0.0.mca", "patch-2", "hash-2", 250)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), v2.Seq)
	assert.Equal(t, OperationUpdate, v2.Operation)
	assert.Equal(t, "hash-2", v2.Hash)
	assert.Equal(t, int64(250), v2.Size)

	// Verify current object reflects update
	objs, err := vm.GetObjects()
	require.NoError(t, err)
	require.Len(t, objs, 1)
	assert.Equal(t, ObjectId("world/r.0.0.mca"), objs[0].ObjectId)
	assert.Equal(t, v2.Seq, objs[0].LatestSeq)
	assert.Equal(t, "hash-2", objs[0].Hash)
	assert.Equal(t, int64(250), objs[0].Size)

	// Overwrite via Create deletes old versions and advances seq
	v3, err := vm.Create("world/r.0.0.mca", "hash-3", 300)
	require.NoError(t, err)
	assert.Greater(t, v3.Seq, v2.Seq)
	assert.Equal(t, OperationCreate, v3.Operation)
	assert.Equal(t, "hash-3", v3.Hash)
	assert.Equal(t, int64(300), v3.Size)

	// Old versions for this object should be gone; Since normalizes OperationOverwrite to OperationCreate
	since, err := vm.Since(0)
	require.NoError(t, err)
	require.Len(t, since, 1)
	assert.Equal(t, v3.Seq, since[0].Seq)
	assert.Equal(t, OperationCreate, since[0].Operation)

	// Clients synced up to v2 still see the overwrite as OperationCreate
	sinceV2, err := vm.Since(v2.Seq)
	require.NoError(t, err)
	require.Len(t, sinceV2, 1)
	assert.Equal(t, v3.Seq, sinceV2[0].Seq)
	assert.Equal(t, OperationCreate, sinceV2[0].Operation)

	// Delete
	v4, err := vm.Delete("world/r.0.0.mca")
	require.NoError(t, err)
	assert.Greater(t, v4.Seq, v3.Seq)
	assert.Equal(t, OperationDelete, v4.Operation)

	// Object should be gone
	objs, err = vm.GetObjects()
	require.NoError(t, err)
	assert.Empty(t, objs)
}

func TestVersionManagerNotFoundErrors(t *testing.T) {
	vm := newTestVersionManager(t)

	_, err := vm.Update("missing", "patch", "hash", 10)
	assert.ErrorIs(t, err, ErrNotFound)

	_, err = vm.Delete("missing")
	assert.ErrorIs(t, err, ErrNotFound)

	// Failed update/delete should not leave orphan versions behind
	since, err := vm.Since(0)
	require.NoError(t, err)
	assert.Empty(t, since)
}

func TestVersionManagerSince(t *testing.T) {
	vm := newTestVersionManager(t)

	v1, err := vm.Create("a", "h1", 10)
	require.NoError(t, err)
	v2, err := vm.Update("a", "p2", "h2", 20)
	require.NoError(t, err)
	v3, err := vm.Delete("a")
	require.NoError(t, err)

	// Since(0) collapses Create(v1) + Update(v2) into a single Create with v2's metadata, followed by Delete(v3).
	all, err := vm.Since(0)
	require.NoError(t, err)
	require.Len(t, all, 2)
	assert.Equal(t, v2.Seq, all[0].Seq)
	assert.Equal(t, OperationCreate, all[0].Operation)
	assert.Equal(t, "h2", all[0].Hash)
	assert.Equal(t, int64(20), all[0].Size)
	assert.Equal(t, v3.Seq, all[1].Seq)
	assert.Equal(t, OperationDelete, all[1].Operation)

	// Since(v1.Seq) has no Create/Overwrite, so Update(v2) and Delete(v3) are both returned as-is.
	after1, err := vm.Since(v1.Seq)
	require.NoError(t, err)
	require.Len(t, after1, 2)
	assert.Equal(t, []uint64{v2.Seq, v3.Seq}, []uint64{after1[0].Seq, after1[1].Seq})
	assert.Equal(t, OperationUpdate, after1[0].Operation)
	assert.Equal(t, OperationDelete, after1[1].Operation)

	after3, err := vm.Since(v3.Seq)
	require.NoError(t, err)
	assert.Empty(t, after3)
}

func TestVersionManagerSinceCollapsesOverwriteAndUpdates(t *testing.T) {
	vm := newTestVersionManager(t)

	v1, err := vm.Create("a", "h1", 10)
	require.NoError(t, err)
	_, err = vm.Create("b", "hb1", 5)
	require.NoError(t, err)

	// Overwrite "a", update "a" twice, then update "b" last so "b" (created earlier) ends up with the highest Seq.
	_, err = vm.Create("a", "h2", 20)
	require.NoError(t, err)
	_, err = vm.Update("a", "p3", "h3", 30)
	require.NoError(t, err)
	va4, err := vm.Update("a", "p4", "h4", 40)
	require.NoError(t, err)
	vb2, err := vm.Update("b", "pb2", "hb2", 15)
	require.NoError(t, err)

	// Client synced up to v1 should see collapsed Creates ordered ascending by final Seq: a (va4), then b (vb2).
	got, err := vm.Since(v1.Seq)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Less(t, got[0].Seq, got[1].Seq)

	assert.Equal(t, ObjectId("a"), got[0].ObjectId)
	assert.Equal(t, OperationCreate, got[0].Operation)
	assert.Equal(t, va4.Seq, got[0].Seq)
	assert.Equal(t, "h4", got[0].Hash)
	assert.Equal(t, int64(40), got[0].Size)

	assert.Equal(t, ObjectId("b"), got[1].ObjectId)
	assert.Equal(t, OperationCreate, got[1].Operation)
	assert.Equal(t, vb2.Seq, got[1].Seq)
	assert.Equal(t, "hb2", got[1].Hash)
	assert.Equal(t, int64(15), got[1].Size)
}

func TestVersionManagerLatestVersions(t *testing.T) {
	vm := newTestVersionManager(t)

	// Empty DB returns empty slice and seq 0
	seq, err := vm.LatestSeq()
	require.NoError(t, err)
	assert.Equal(t, uint64(0), seq)

	empty, latestSeq, err := vm.LatestVersions()
	require.NoError(t, err)
	assert.Empty(t, empty)
	assert.Equal(t, uint64(0), latestSeq)

	_, err = vm.Create("a", "hash-a1", 10)
	require.NoError(t, err)
	b1, err := vm.Create("b", "hash-b1", 20)
	require.NoError(t, err)
	_, err = vm.Create("c", "hash-c1", 30)
	require.NoError(t, err)

	a2, err := vm.Update("a", "patch-a2", "hash-a2", 15)
	require.NoError(t, err)
	cDel, err := vm.Delete("c")
	require.NoError(t, err)

	seq, err = vm.LatestSeq()
	require.NoError(t, err)
	assert.Equal(t, cDel.Seq, seq)

	got, latestSeq, err := vm.LatestVersions()
	require.NoError(t, err)
	assert.Equal(t, cDel.Seq, latestSeq)
	require.Len(t, got, 2)

	// Ordered by latest_seq ascending: b (seq 2), then a (seq 4).
	assert.Equal(t, b1.Seq, got[0].Seq)
	assert.Equal(t, ObjectId("b"), got[0].ObjectId)
	assert.Equal(t, OperationCreate, got[0].Operation)
	assert.Equal(t, "hash-b1", got[0].Hash)
	assert.Equal(t, int64(20), got[0].Size)

	assert.Equal(t, a2.Seq, got[1].Seq)
	assert.Equal(t, ObjectId("a"), got[1].ObjectId)
	assert.Equal(t, OperationCreate, got[1].Operation)
	assert.Equal(t, "hash-a2", got[1].Hash)
	assert.Equal(t, int64(15), got[1].Size)
}

func TestVersionManagerImport(t *testing.T) {
	server := newTestVersionManager(t)
	client := newTestVersionManager(t)

	// Server creates a, b and updates a
	_, err := server.Create("a", "ha1", 10)
	require.NoError(t, err)
	_, err = server.Create("b", "hb1", 20)
	require.NoError(t, err)
	va2, err := server.Update("a", "pa2", "ha2", 15)
	require.NoError(t, err)

	// Initial bootstrap import into client
	initial, seq1, err := server.LatestVersions()
	require.NoError(t, err)
	require.NoError(t, client.Import(initial...))

	clientSeq, err := client.LatestSeq()
	require.NoError(t, err)
	assert.Equal(t, seq1, clientSeq)
	assert.Equal(t, va2.Seq, clientSeq)

	// Server overwrites a, updates b, and creates+deletes c
	_, err = server.Create("a", "ha3", 30)
	require.NoError(t, err)
	vb2, err := server.Update("b", "pb2", "hb2", 25)
	require.NoError(t, err)
	_, err = server.Create("c", "hc1", 5)
	require.NoError(t, err)
	vcDel, err := server.Delete("c")
	require.NoError(t, err)

	// Incremental import via Since
	delta, err := server.Since(clientSeq)
	require.NoError(t, err)
	require.NoError(t, client.Import(delta...))

	// Client latest seq matches server
	clientSeq, err = client.LatestSeq()
	require.NoError(t, err)
	assert.Equal(t, vcDel.Seq, clientSeq)

	// Client objects match server objects (a=ha3, b=hb2; c deleted)
	objs, err := client.GetObjects()
	require.NoError(t, err)
	require.Len(t, objs, 2)

	objByID := map[ObjectId]Object{}
	for _, o := range objs {
		objByID[o.ObjectId] = o
	}
	assert.Equal(t, "ha3", objByID["a"].Hash)
	assert.Equal(t, int64(30), objByID["a"].Size)
	assert.Equal(t, "hb2", objByID["b"].Hash)
	assert.Equal(t, vb2.Seq, objByID["b"].LatestSeq)

	// Old versions of "a" before the overwrite were deleted from client history
	allClient, err := client.Since(0)
	require.NoError(t, err)
	var aVersions []Version
	for _, v := range allClient {
		if v.ObjectId == "a" {
			aVersions = append(aVersions, v)
		}
	}
	require.Len(t, aVersions, 1)
	assert.Equal(t, "ha3", aVersions[0].Hash)
}
