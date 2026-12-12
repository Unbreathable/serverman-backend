package blockbucket

const (
	// MaxFileSize is the maximum allowed size for a single synced object (512 MiB).
	// Comfortably covers large Minecraft mods (e.g. Cobblemon ~60 MB, Pixelmon ~400 MB)
	// while blocking accidental multi-GB files.
	MaxFileSize int64 = 512 << 20

	// MaxPatchSize is the maximum allowed size for a single uploaded patch (512 MiB).
	MaxPatchSize int64 = 512 << 20

	// MaxObjectIdLength is the maximum allowed byte length of an ObjectId.
	MaxObjectIdLength = 512

	// MaxUpdatesBeforeCollapse is the number of sequential updates to an object
	// before a syncing client collapses them into a single full Create download.
	MaxUpdatesBeforeCollapse = 5
)
