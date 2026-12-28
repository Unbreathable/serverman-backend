package orchestrate

import (
	"context"
	"time"

	"resty.dev/v3"
)

// Profile defines the game-specific configuration for Orchestrate: What assets to download/link, which files to back up, how to launch/stop the server, and whether optional syncers like the chunk syncer are enabled.
type Profile struct {
	ID   string
	Name string

	// Assets are files or archives to download (or write from embedded bytes) during setup.
	Assets []ProfileAsset

	// Watch specifies which files, glob patterns, and directories inside filesDir should be backed up.
	Watch []WatchRule

	// Ignore lists directories or file patterns (relative to filesDir) to skip globally.
	// Supports relative paths, basenames, and filepath.Match glob patterns (e.g. "logs", "*.tmp", "session.lock", "region/*.mca").
	Ignore []string

	// Launch configures how the game server process is prepared, started, detected as ready, and stopped.
	Launch LaunchConfig

	// EnableChunkSyncer enables the Unix-socket ChunkSyncer alongside NotificationSyncer.
	EnableChunkSyncer bool
}

// AssetArchive describes how a downloaded asset should be extracted.
type AssetArchive string

const (
	ArchiveNone  AssetArchive = ""
	ArchiveZip   AssetArchive = "zip"
	ArchiveTarGz AssetArchive = "tar.gz"
)

// AssetURLResolver dynamically resolves a download URL (e.g. Adoptium, Fabric meta, Modrinth).
type AssetURLResolver func(ctx context.Context, client *resty.Client) (string, error)

// ProfileAsset describes a single runtime, JAR, mod, or file required by a profile.
type ProfileAsset struct {
	// Name is a human-readable identifier used for logging and errors.
	Name string

	// Source: set exactly one of URL, ResolveURL, or Embedded.
	URL        string
	ResolveURL AssetURLResolver
	Embedded   []byte

	// Dest is the target path relative to runtimesDir (when Shared is true) or filesDir (when Shared is false).
	Dest string

	// Shared stores the asset under runtimesDir so it can be reused across servers.
	Shared bool

	// Archive specifies extraction format if the downloaded asset is an archive.
	Archive AssetArchive

	// SymlinkTo optionally links this shared asset into filesDir at the given relative path.
	SymlinkTo string

	// OS optionally restricts this asset to specific GOOS values (e.g. "windows", "darwin", "linux").
	// Empty/nil matches all operating systems.
	OS []string

	// Arch optionally restricts this asset to specific GOARCH values (e.g. "amd64", "arm64").
	// Empty/nil matches all architectures.
	Arch []string
}

// WatchRule defines a file, glob pattern, or directory (relative to filesDir) that NotificationSyncer should back up.
type WatchRule struct {
	// Path is relative to filesDir (an exact file, a filepath.Match glob pattern, or a directory when Recursive is true).
	Path string

	// Recursive backs up all files under Path when Path is a directory.
	Recursive bool
}

// StopStrategy defines how Orchestrate gracefully stops the server process.
type StopStrategy string

const (
	StopStdin     StopStrategy = "stdin"
	StopInterrupt StopStrategy = "interrupt"
)

// LaunchContext provides runtime paths and settings to profile hooks when starting the server.
type LaunchContext struct {
	FilesDir    string
	RuntimesDir string
	ChunkSock   string
	Port        uint
	DevMode     bool
}

// LaunchConfig describes how to prepare, start, detect readiness, and stop the server process.
type LaunchConfig struct {
	// PreStart runs right before launching the process (e.g. updating server.properties).
	PreStart func(ctx context.Context, lc LaunchContext) error

	// BuildCommand returns the executable, arguments, and extra environment variables for the process.
	BuildCommand func(lc LaunchContext) (bin string, args []string, env []string, err error)

	// ReadyLine is a stdout substring indicating the server is ready for players (e.g. "Done (").
	ReadyLine string

	// StopStrategy controls graceful shutdown (stdin command or interrupt signal).
	StopStrategy StopStrategy

	// StopCommand is written to stdin when StopStrategy is StopStdin (e.g. "stop\n").
	StopCommand string

	// StopTimeout is how long to wait for graceful exit before killing the process.
	StopTimeout time.Duration
}
