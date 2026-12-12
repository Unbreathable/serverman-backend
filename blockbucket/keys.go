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

// PatchBlobKey returns the blob storage key for an update patch at the given sequence number.
func PatchBlobKey(seq uint64) string {
	return fmt.Sprintf("%s%d", PrefixPatch, seq)
}

// IsRealFileId reports whether objectId refers to a regular file under the server's files directory.
func IsRealFileId(objectId string) bool {
	return strings.HasPrefix(objectId, PrefixFile)
}

// IsVirtualFileId reports whether objectId refers to a virtual (non-filesystem) object.
func IsVirtualFileId(objectId string) bool {
	return strings.HasPrefix(objectId, PrefixVirtual)
}
