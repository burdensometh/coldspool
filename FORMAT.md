# ColdSpool v1 format

All binary integers are unsigned little endian. SHA-256 values in binary media occupy 32 bytes and in text are 64 hexadecimal digits. An identifier is 1–64 ASCII characters and starts with an alphanumeric character. Its remaining characters can also include dash, underscore and dot, with a non-dot final character.

## Sequential volume

An archive root contains `volumes/ID.csp` and its independent `volumes/ID.watermark`. A volume holds a 113-byte header, adjacent frames and, if sealed, an index and trailer.

| Item | Field order |
| --- | --- |
| Header | `CSPVOL01`, identifier length u8, identifier zero-padded to 64 bytes, capacity u64, SHA-256 of the preceding header bytes |
| Frame header | `REC1`, kind u8, tier u8, object key length u8, operation ID length u8, generation u64, payload size u64, archive Unix timestamp u64, payload SHA-256, object key, operation ID |
| Frame body | Exactly the payload size, including zero-length payloads |
| Index | `CSPIDX01`, count u64, committed data end u64, adjacent index entries, SHA-256 of the preceding index bytes |
| Index entry | Frame start u64, frame end u64 exclusive, SHA-256 of frame header including key and operation |
| Trailer | `CSPEND01` and index byte size u64 excluding the trailer |

Kinds are 0 for original archive and 1 for rearchive copy. Tiers are 0 for rush, 1 for standard, and 2 for bulk. Count and seal bounds are recorded independently per volume. The writer reserves the full index and trailer cost before appending a batch. Open-volume bytes after the committed data end have no committed meaning. Readers mount only sealed volumes and validate requested coordinates against the sealed index and full record identity.

## Text state

A snapshot has an exact `COLD-SPOOL-…-V1` header line, tab-delimited rows with newline endings, then a final `SHA256` row. Its checksum covers the header, data rows and their newline delimiters. The active file is replaced only after its sibling temporary file is written and synchronized.

| Location | Data rows in v1 |
| --- | --- |
| `config.v1` | Drive ID, default volume capacity and maximum archive batch bytes |
| `volumes/ID.watermark` | Volume ID, committed record count, committed data end and sealed end or a dash |
| `volumes/ID.retired` | Logically retired volume ID |
| `ingest/writer.v1` | Active writer volume ID |
| `catalog/objects.v1` | Original rows tagged A with key, generation, tier, length, digest, archive epoch, volume, extent, and operation. Each following M row records a preferred-location move and each R row records an additional replica, both with key, generation, volume, extent and operation |
| `retrieve/requests.v1` | Request ID, sequence, destination, tier, state, attempts, key, generation, volume, extent, length, digest and optional failure detail. The ticket stays pinned to its enqueue-time position even when staging falls back to another placement |
| `staging/REQUEST.v1` | V2 snapshot: request ID, pinned ticket and the served ticket naming the volume and extent actually read. Legacy V1 snapshots hold request ID and one ticket, which is interpreted as both |
| `receipts/REQUEST.intent.v1` and `receipts/REQUEST.delivery.v1` | V2 snapshots: request ID, destination ID, pinned ticket and served ticket. Legacy V1 snapshots hold request ID, destination ID and one ticket, interpreted as both |
| `repair/OP.plan.v1` | V2 snapshot: operation ID, repair kind (`move` or `replica`), tier, destination volume and archive epoch on the first row, followed by a source ticket. Legacy V1 snapshots omit the kind and are interpreted as `move` |
| `repair/OP.receipt.v1` | V2 snapshot: operation ID, repair kind and tier on the first row, followed by source and destination ticket rows. Legacy V1 snapshots omit the kind and are interpreted as `move` |

Extent fields are start and exclusive end. A ticket comprises key, generation, volume, extent, length and digest. Text state uses lowercase tier names. Missing empty catalog and queue snapshots represent an archive with no such entries yet.

### Replicas and retrieval fallback

A replica (catalog row `R`) is a second sealed placement of the same generation carrying the same digest and length. Creating one never allocates a generation and never changes the preferred placement, which remains the latest move (`M`) or the original (`A`). The destination copy has no read eligibility until its volume is sealed and its bytes have been read back against the source digest; only then is the catalog row and repair receipt published. Every earlier placement stays valid, so a generation can be read from more than one volume.

Retrieval builds a read chain per generation: the preferred placement first, then each remaining sealed placement with duplicate extents removed. Staging tries positions in that order; a failed mount or read falls back only to another valid placement of the same generation. If every position fails, the request is marked failed and no staging bytes or stage receipt are published. The queued ticket remains pinned to the position captured at enqueue time, while V2 stage and delivery receipts additionally record the served ticket that identifies the volume and extent which actually supplied the bytes. Legacy V1 receipts without a served ticket are still accepted and treat their single ticket as both.

In `scripts/v1-roundtrip.sh`, the native writer creates a sealed volume, rolls the active writer, stops with an uncommitted tail on the next volume, and leaves unfinished retrievals. The script copies that state and reopens the copy using fresh native processes.
