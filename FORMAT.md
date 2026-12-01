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
| `retrieve/requests.v1` | Request ID, sequence, destination, tier, state, attempts, key, generation, volume, extent, length, digest and optional failure detail |
| `staging/REQUEST.v1` | Request ID and ticket. The payload is `staging/REQUEST.bin` |
| `receipts/REQUEST.intent.v1` and `receipts/REQUEST.delivery.v1` | Request ID, destination ID and ticket |
| `repair/OP.plan.v1` | Operation ID, tier, destination volume and archive epoch on the first row, followed by a source ticket |
| `repair/OP.receipt.v1` | Operation ID and tier on the first row, followed by source and destination ticket rows |

Extent fields are start and exclusive end. A ticket comprises key, generation, volume, extent, length and digest. Text state uses lowercase tier names. Missing empty catalog and queue snapshots represent an archive with no such entries yet. In `scripts/v1-roundtrip.sh`, the native writer creates a sealed volume, rolls the active writer, stops with an uncommitted tail on the next volume, and leaves unfinished retrievals. The script copies that state and reopens the copy using fresh native processes.

## Derived open-volume index

An open volume has frames but no sealed index. To avoid re-reading every committed frame on each append or receipt lookup, the writer maintains a derived auxiliary index under `.aux/`:

| Location | Data rows |
| --- | --- |
| `.aux/ID.keys.v1` | `V` header row with volume, committed record count, committed data end, batch file count and copy count, then one `K` row per original object key with its highest committed generation |
| `.aux/ID/BATCH.v1` | `V` header row with volume, batch id, record count after commit, data end after commit and row count, then one `R` row per committed record under that operation |

This state is derived, not authoritative. It is trusted only when the keys snapshot's record count and data end equal the `.watermark` file. A missing, unreadable or stale snapshot, a listed reference with no batch file, or a batch file whose records exceed the committed watermark triggers one full scan from the header, which rebuilds the whole index from confirmed frames before answering. The writer records the batch files first and the keys snapshot last, and only after the watermark commit, so a stop before the watermark never makes an unconfirmed frame visible as a receipt. Sealed volumes revalidate against their native seal index and are not served from this auxiliary state.

`archive` and `archive-receipt` report `frames_read`: the number of committed frames actually read from volume media to satisfy the call. On a steady-state open volume a repeat append, a regular append, and an old-batch receipt report `0`; only the first access after a cold or stale auxiliary state reports the committed history length once.

