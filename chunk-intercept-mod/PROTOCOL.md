# ChunkSyncer Unix socket protocol v2

One persistent Unix stream per server at `SERVERMAN_CHUNK_SOCK`. All integers
are unsigned and big-endian. Lengths count bytes. Fields follow each other
without padding. No handshake or version prefix. Operations 1–4 retain their
original layouts. Both peers must support op 5 before deploying this mod.

Every request starts with `op:u8 reqId:u32`. Every response starts with
`reqId:u32 status:u8`. Echo the ID exactly. IDs are unique while outstanding.
Responses may arrive out of order. Serialize each complete frame on the
writer and read exactly each field's length, even across partial reads.

| Op  | Name      | Request body                      | OK response body                               |
| --- | --------- | --------------------------------- | ---------------------------------------------- |
| 1   | GET       | key                               | data                                           |
| 2   | PUT       | key data                          | empty                                          |
| 3   | DELETE    | key                               | empty                                          |
| 4   | BATCH_GET | count then count keys             | count then count read results in request order |
| 5   | BATCH_PUT | count then count (key data) pairs | empty                                          |

- **key** is a u16 length followed by 1–512 bytes of UTF-8.
- **data** is a u32 length followed by a complete uncompressed binary NBT
  document including the root tag. The Go helper handles all diff generation.
- **count** is a u16 from 1 through 512. BATCH_PUT keys must be distinct.
- **read result** is a u8 found flag. Zero means confirmed absence. One is
  followed immediately by data. BATCH_GET must echo the original count.
- **status** is 0 for OK, 1 for NOT_FOUND (GET or DELETE only), or 2 for
  ERROR. Nonzero statuses have no body. A failed lookup fails the entire
  BATCH_GET. Never convert a storage or transport failure into a miss.

Use `virtual:chunk:<dimension>:<chunkX>:<chunkZ>`. Coordinates are signed
decimal. Use the path for vanilla dimensions and the full identifier for
custom ones. Split coordinates from the right. Examples include
`virtual:chunk:the_nether:-3:12` and `virtual:chunk:example:moon:4:7`.

## Saves and limits

BATCH_PUT has one acknowledgement for the whole frame. For example, a successful
batch with ID 42 returns exactly `00 00 00 2a 00`. Send OK only after all writes
are durably stored locally. Remote uploads can run later. On failure send ERROR.
Partial writes are possible. An error or lost acknowledgement leaves the
outcome uncertain. The mod fails the outstanding saves and requires restart.
Wait for acknowledgement before a dependent operation on the same key.

[Blockbucket](../blockbucket/limits.go) allows 512 keys per GetStream and
512 bytes per object ID. This protocol uses the same count for writes.
The socket limits the sum of NBT bytes in a frame to 512 MiB, including
single operations. This is a buffering limit separate from Blockbucket's
per-object limit. Reject invalid framing or oversized fields by closing
the connection. The mod targets smaller write batches to limit memory use.
