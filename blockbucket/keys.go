package blockbucket

import (
	"fmt"
	"path/filepath"
	"strings"
)

//go:generate msgp

// ObjectId identifies a logical object (either a real file or a virtual object).
type ObjectId string

const (
	ObjectPrefixFile    = "files:"
	ObjectPrefixVirtual = "virtual:"
)

// FileObjectId builds an ObjectId for a regular server file relative to the server's files directory.
func FileObjectId(relPath string) ObjectId {
	return ObjectId(ObjectPrefixFile + filepath.ToSlash(relPath))
}

// VirtualObjectId builds an ObjectId for a virtual (non-filesystem) object.
func VirtualObjectId(id string) ObjectId {
	return ObjectId(ObjectPrefixVirtual + id)
}

// IsRealFile reports whether the ObjectId refers to a regular file under the server's files directory.
func (id ObjectId) IsRealFile() bool {
	return strings.HasPrefix(string(id), ObjectPrefixFile)
}

// IsVirtualFile reports whether the ObjectId refers to a virtual (non-filesystem) object.
func (id ObjectId) IsVirtualFile() bool {
	return strings.HasPrefix(string(id), ObjectPrefixVirtual)
}

// CompleteKey returns the blob storage key for the complete contents of this object.
func (id ObjectId) CompleteKey() BlobKey {
	return CompleteBlobKey(id)
}

// PatchKey returns the blob storage key for an update patch targeting this object and patchId.
func (id ObjectId) PatchKey(patchId string) BlobKey {
	return PatchBlobKey(id, patchId)
}

// PendingKey returns the blob storage key for a locally staged, unconfirmed version of this object.
func (id ObjectId) PendingKey() BlobKey {
	return PendingBlobKey(id)
}

// BlobKey identifies a blob in Storage (complete, patch, or pending).
type BlobKey string

const (
	BlobPrefixComplete = "complete:"
	BlobPrefixPatch    = "patch:"
	BlobPrefixPending  = "pending:"
)

// CompleteBlobKey returns the blob storage key for the complete contents of an object.
func CompleteBlobKey(objectId ObjectId) BlobKey {
	return BlobKey(BlobPrefixComplete + string(objectId))
}

// PatchBlobKey returns the blob storage key for an update patch targeting objectId and patchId.
func PatchBlobKey(objectId ObjectId, patchId string) BlobKey {
	return BlobKey(fmt.Sprintf("%s%s:%s", BlobPrefixPatch, objectId, patchId))
}

// PendingBlobKey returns the blob storage key for a locally staged, unconfirmed object.
func PendingBlobKey(objectId ObjectId) BlobKey {
	return BlobKey(BlobPrefixPending + string(objectId))
}

// CompleteObjectId strips BlobPrefixComplete and returns the ObjectId if k is a complete blob key.
func (k BlobKey) CompleteObjectId() (ObjectId, bool) {
	id, ok := strings.CutPrefix(string(k), BlobPrefixComplete)
	if !ok || id == "" {
		return "", false
	}
	return ObjectId(id), true
}
