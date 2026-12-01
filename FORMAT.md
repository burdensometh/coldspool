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
| `catalog/objects.v1` | Original rows tagged A with key, generation, tier, length, digest, archive epoch, volume, extent, operation and optional retention policy id plus tier duration in days. Each following M row records a move with key, generation, volume, extent and operation |
| `catalog/policies.v1` | One row per retention policy version: id, active marker and rush, standard and bulk durations in days. Exactly one row is active |
| `catalog/backfill.v1` | One resumable backfill cursor: next catalog asset, stamped count and scanned count. Absent when no backfill is in progress |
| `retrieve/requests.v1` | Request ID, sequence, destination, tier, state, attempts, key, generation, volume, extent, length, digest and optional failure detail |
| `staging/REQUEST.v1` | Request ID and ticket. The payload is `staging/REQUEST.bin` |
| `receipts/REQUEST.intent.v1` and `receipts/REQUEST.delivery.v1` | Request ID, destination ID and ticket |
| `repair/OP.plan.v1` | Operation ID, tier, destination volume and archive epoch on the first row, followed by a source ticket |
| `repair/OP.receipt.v1` | Operation ID and tier on the first row, followed by source and destination ticket rows |

Extent fields are start and exclusive end. A ticket comprises key, generation, volume, extent, length and digest. Text state uses lowercase tier names. Missing empty catalog and queue snapshots represent an archive with no such entries yet.

### Retention provenance

Retention deadlines are advisory: an object past its deadline remains retrievable. A catalog `A` row written by the original v1 release has ten identity fields and no trailing retention fields; when read it is understood to carry the built-in `v1` rule (30, 90 and 365 days for rush, standard and bulk, counted from the archive epoch) until the retention backfill stamps it. Stamped rows, and every row written by a policy-versioning release, append two fields: the policy id that produced the deadline and the tier duration in days that was in effect when the entry was sealed. A catalog may therefore mix ten- and twelve-field rows while a backfill is in progress; the extra fields are provenance only and never change an entry's generation, placements, digest, archive epoch or retrieval ticket.

`catalog policy activate` appends a new version to `policies.v1` and makes it the sole active rule for entries sealed afterwards; existing entries keep the version and duration they were sealed with. The built-in `v1` policy always exists and is implied when `policies.v1` is absent on an older archive. `catalog backfill` stamps legacy rows in catalog order, persisting its cursor before each entry and atomically rewriting the catalog after each stamp, so a stopped or bounded run resumes without recomputing rows that already carry explicit provenance, including objects archived while the backfill was paused.

In `scripts/v1-roundtrip.sh`, the native writer creates a sealed volume, rolls the active writer, stops with an uncommitted tail on the next volume, and leaves unfinished retrievals. The script copies that state and reopens the copy using fresh native processes.
