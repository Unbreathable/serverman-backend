package blockbucket

import (
	"fmt"
	"path/filepath"
	"strings"
)

const (
	PrefixFile     = "files:"
	PrefixVirtual  = "virtual:"
	PrefixComplete = "complete:"
	PrefixPatch    = "patch:"
	PrefixPending  = "pending:"
)

// FileObjectId builds an ObjectId for a regular server file relative to the server's files directory.
func FileObjectId(relPath string) string {
	return PrefixFile + filepath.ToSlash(relPath)
}

// VirtualObjectId builds an ObjectId for a virtual (non-filesystem) object.
func VirtualObjectId(id string) string {
	return PrefixVirtual + id
}

// CompleteBlobKey returns the blob storage key for the complete contents of an object.
func CompleteBlobKey(objectId string) string {
	return PrefixComplete + objectId
}

// PatchBlobKey returns the blob storage key for an update patch targeting objectId and patchId.
func PatchBlobKey(objectId, patchId string) string {
	return fmt.Sprintf("%s%s:%s", PrefixPatch, objectId, patchId)
}

// PendingBlobKey returns the blob storage key for a locally staged, unconfirmed object.
func PendingBlobKey(objectId string) string {
	return PrefixPending + objectId
}

// IsRealFileId reports whether objectId refers to a regular file under the server's files directory.
func IsRealFileId(objectId string) bool {
	return strings.HasPrefix(objectId, PrefixFile)
}

// IsVirtualFileId reports whether objectId refers to a virtual (non-filesystem) object.
func IsVirtualFileId(objectId string) bool {
	return strings.HasPrefix(objectId, PrefixVirtual)
}
