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
| `deliveries/journal.v2` | Append-only position-addressed delivery log (see below) |
| `deliveries/import.v2` | Durable v1 receipt migration boundary |
| `deliveries/reconcile.v2` | Latest offline delivery reconciliation report |
| `repair/OP.plan.v1` | Operation ID, tier, destination volume and archive epoch on the first row, followed by a source ticket |
| `repair/OP.receipt.v1` | Operation ID and tier on the first row, followed by source and destination ticket rows |

Extent fields are start and exclusive end. A ticket comprises key, generation, volume, extent, length and digest. Text state uses lowercase tier names. Missing empty catalog and queue snapshots represent an archive with no such entries yet. In `scripts/v1-roundtrip.sh`, the native writer creates a sealed volume, rolls the active writer, stops with an uncommitted tail on the next volume, and leaves unfinished retrievals. The script copies that state and reopens the copy using fresh native processes.

## Delivery log (v2)

The v1 per-request delivery receipts remain the durable proof of an individual publication and are never removed. The v2 delivery log adds a single, append-only, position-addressable record stream that both imported historical receipts and new deliveries join.

`deliveries/journal.v2` opens with an exact `COLD-SPOOL-DELIVERY-LOG-V2` header line. Each subsequent line is one tab-delimited record followed by its own SHA-256 checksum (64 hex digits) over the record body without the checksum field:

| Field | Meaning |
| --- | --- |
| position | Dense one-based u64, never reused; positions increment by exactly one per row |
| origin | `L` for a receipt imported from v1, `N` for a delivery journaled natively |
| request | Original retrieve request identifier |
| destination | Reserved destination identifier |
| key, generation | Object key and the pinned object generation |
| volume, offset, end | Pinned media location (extent start and exclusive end) |
| length | Payload byte length |
| digest | Payload SHA-256 |
| checksum | SHA-256 of the preceding tab-joined fields on that row |

Rows validate their own checksum, so an interrupted append leaves a torn final line that fails independently of the confirmed prefix. Readers recover by truncating the file to the byte end of the last valid row; rows before the tail must still be dense and carry unique request and destination identifiers. Replay is a range read over positions and never writes a delivered file or performs a delivery.

`deliveries/import.v2` is a checksummed snapshot with header `COLD-SPOOL-DELIVERY-IMPORT-V2`. Each `I\trequest` row names a confirmed v1 receipt that already occupies a journal position; a final `D\tcomplete` row marks that a full scan found no remaining importable receipt. Migration resumes from this boundary: receipts listed there are never imported twice, and unreadable receipts are reported rather than marked complete. Legacy receipts are ordered by their durable retrieve queue sequence, falling back to request identifier, so assigned positions are stable across reruns.

`deliveries/reconcile.v2` (header `COLD-SPOOL-DELIVERY-RECONCILE-V2`) stores the latest read-only reconciliation. Each finding row records a kind (`legacy-unreadable`, `legacy-not-imported`, `legacy-journal-mismatch`, `catalog-mismatch`, `artifact-mismatch`, `unowned-destination`, `journal-unreadable`), the subject identifier and a sanitized detail. Catalog findings compare the receipt's generation and media placement against the sealed catalog; artifact findings hash the final delivered file against the receipt digest and length.
