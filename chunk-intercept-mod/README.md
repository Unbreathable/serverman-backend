# Serverman chunk storage

Build with Java 25 on Linux using `./gradlew build`. This includes a Fabric
integration test against a temporary Unix socket. Install the JAR from
`build/libs/` in the Fabric 26.3 dedicated server's mods directory.

Start the helper first and set `SERVERMAN_CHUNK_SOCK` to its absolute socket
path in the server process. Use a separate socket per world. Without this
variable the server uses vanilla storage. With it, terrain files are ignored.
Import any existing terrain into the helper before enabling this mod.
Entities and POIs continue to use their region files.

The helper stores raw, uncompressed binary NBT (including the root tag).
Vanilla dimensions use their path, custom dimensions retain the namespace.
A missing GET means Minecraft may generate the chunk. Only return NOT_FOUND
for confirmed absence. Acknowledge writes after local durable storage and
handle remote uploads separately. There is no separate flush operation.

The client caps payloads at 512 MiB per chunk or aggregate batch. A helper
error, disconnect or 30-second request timeout disables the connection for
the rest of the process. Stop the server and investigate before restarting.
Minecraft may continue running after I/O errors. The mod has no retry queue.

## [Socket protocol](PROTOCOL.md) and batching

The worker sends up to 512 pending saves in one BATCH_PUT. Single writes
use PUT and deletes use DELETE. Minecraft save futures wait for the helper
acknowledgement. All writes carry complete NBT.

The mod groups up to 512 queued loads or region scan positions per BATCH_GET.
Isolated reads use GET. Each terrain storage caches up to 8,192 results
(including misses) or 32 MiB of payloads. Writes and deletes invalidate
cached results. The running server must be the only writer to this world.

## Dedicated server check

A Fabric 26.3 server restarted with 1,083 persistent chunks, then ran
`forceload add 6144 6144 6383 6383`, `save-all flush` and `stop`.
A local simulator added 300 ms per read response and acknowledged saves
in memory. The trace recorded the following counts.

| Operation | Socket requests | Keys |
| --- | ---: | ---: |
| Restart reads | 4 | 1,323 |
| New terrain reads | 13 | 4,096 |
| Saves across the run | 52 | 3,265 |

Of the saves, 3,247 went through 34 batches and 18 used individual PUTs.
Batch sizes depend on scheduling. Each dimension waits for one batch before
requesting the next. The new terrain read requests spanned 3.66 seconds
from first to last arrival, excluding the final response and generation
time. Remote throughput and durable storage latency remain untested.
