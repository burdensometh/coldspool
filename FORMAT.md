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
| `catalog/objects.v1` | Original rows tagged A with key, generation, tier, length, digest, archive epoch, volume, extent, and operation. Each following M row records a move with key, generation, volume, extent and operation |
| `retrieve/requests.v1` | Whole-object rows hold request ID, sequence, destination, tier, state, attempts, key, generation, volume, extent, length, digest and optional failure detail (14 fields). A partial-object request appends three range columns: inclusive start, exclusive end and the interval digest or a dash until staged (17 fields) |
| `staging/REQUEST.v1` | Request ID and ticket. The payload is `staging/REQUEST.bin` |
| `staging/REQUEST.range.v1` | One range stage receipt per partial request: request ID, the source ticket, the `START..END` interval and the interval-result ticket, each on its own row |
| `receipts/REQUEST.intent.v1` and `receipts/REQUEST.delivery.v1` | Whole-object request ID, destination ID and ticket |
| `receipts/REQUEST.range.intent.v1` and `receipts/REQUEST.range.delivery.v1` | Partial-request rows: request ID, destination, the pinned source ticket, the `START..END` interval and the interval-result ticket |
| `repair/OP.plan.v1` | Operation ID, tier, destination volume and archive epoch on the first row, followed by a source ticket |
| `repair/OP.receipt.v1` | Operation ID and tier on the first row, followed by source and destination ticket rows |

Extent fields are start and exclusive end. A ticket comprises key, generation, volume, extent, length and digest. A byte range is written `START..END` with the start included and the end excluded; a non-empty range must lie fully inside the archived object's payload. A partial request pins the same source frame ticket as a whole-object request (generation, physical extent and full-object digest) while its separate interval-result ticket carries the requested byte count and the SHA-256 of just those bytes. The complete source frame is verified before slicing, so a failed source-frame checksum never reaches the destination. Text state uses lowercase tier names. Missing empty catalog and queue snapshots represent an archive with no such entries yet. In `scripts/v1-roundtrip.sh`, the native writer creates a sealed volume, rolls the active writer, stops with an uncommitted tail on the next volume, and leaves unfinished retrievals. The script copies that state and reopens the copy using fresh native processes.
