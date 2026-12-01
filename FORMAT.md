# ColdSpool v1 format

All binary integers are unsigned little endian. SHA-256 values in binary media occupy 32 bytes and in text are 64 hexadecimal digits. An identifier is 1–64 ASCII characters and starts with an alphanumeric character. Its remaining characters can also include dash, underscore and dot, with a non-dot final character.

## Sequential volume

An archive root contains `volumes/ID.csp` and its independent `volumes/ID.watermark`. A volume holds a 113-byte header, adjacent frames and, if sealed, an index and trailer.

| Item | Field order |
| --- | --- |
| Header | `CSPVOL01`, identifier length u8, identifier zero-padded to 64 bytes, capacity u64, SHA-256 of the preceding header bytes |
| Frame header | `REC1`, kind u8, tier u8, object key length u8, operation ID length u8, generation u64, payload size u64, archive Unix timestamp u64, payload SHA-256, object key, operation ID |
| Frame body | Exactly the payload size, including zero-length payloads |
| v1 index | `CSPIDX01`, count u64, committed data end u64, adjacent index entries, SHA-256 of the preceding index bytes |
| v1 index entry | Frame start u64, frame end u64 exclusive, SHA-256 of frame header including key and operation |
| v2 segment index | `CSPIDX02`, count u64, committed data end u64, segment count u64, adjacent segment anchors, LEB128 frame spans, frame header digests, SHA-256 of the preceding index bytes |
| Trailer | `CSPEND01` and index byte size u64 excluding the trailer |

Kinds are 0 for original archive and 1 for rearchive copy. Tiers are 0 for rush, 1 for standard, and 2 for bulk. Count and seal bounds are recorded independently per volume. The writer reserves the full index and trailer cost before appending a batch. Open-volume bytes after the committed data end have no committed meaning. Readers mount only sealed volumes and validate requested coordinates against the sealed index and full record identity.

### Segment index (v2)

The v1 index repeats two absolute u64 coordinates per frame, so its tail grows linearly even when frames are adjacent. The v2 layout groups up to 256 frames per segment and stores, per segment, an absolute anchor u64 (the first frame's start) followed by a u32 frame count. After the anchors come one unsigned LEB128 frame span per frame, then one 32-byte frame header digest per frame. A frame's absolute start is its segment anchor plus the preceding spans inside that segment, so every entry still resolves to the original absolute position; the frame area, frame bytes and all catalog/request tickets are unchanged. Mounting decodes the compact form back into absolute entries, after which reads and binary search behave exactly as on v1.

Newly sealed volumes always carry a v2 index. Native v1 volumes remain mountable: the reader recognizes either marker and the watermark records the active generation. `volume reindex V` rewrites a sealed v1 footer in place as v2. It first re-reads every frame and cross-checks the catalog placements, outstanding retrieval tickets and unfinished repair plan tickets against the frame identities; any registered position that does not resolve to its recorded asset, extent and digest aborts the operation and leaves the v1 layout byte-for-byte intact. A sibling `volumes/V.reindex` intent file, durable footer write and generation-tagged watermark make the switch crash safe: a process reopening at any point reads through whichever index is effective, and re-running the command completes the switch. Repeating it on an already compact volume is a no-op. The watermark's optional fifth field (`v1` or `v2`) records the generation; files without it mean v1.

## Text state

A snapshot has an exact `COLD-SPOOL-…-V1` header line, tab-delimited rows with newline endings, then a final `SHA256` row. Its checksum covers the header, data rows and their newline delimiters. The active file is replaced only after its sibling temporary file is written and synchronized.

| Location | Data rows in v1 |
| --- | --- |
| `config.v1` | Drive ID, default volume capacity and maximum archive batch bytes |
| `volumes/ID.watermark` | Volume ID, committed record count, committed data end and sealed end or a dash, optionally followed by index generation `v1`/`v2` (missing means v1) |
| `volumes/ID.reindex` | Durable intent marker present only while a segment-index switch is in progress; holds the volume ID |
| `volumes/ID.retired` | Logically retired volume ID |
| `ingest/writer.v1` | Active writer volume ID |
| `catalog/objects.v1` | Original rows tagged A with key, generation, tier, length, digest, archive epoch, volume, extent, and operation. Each following M row records a move with key, generation, volume, extent and operation |
| `retrieve/requests.v1` | Request ID, sequence, destination, tier, state, attempts, key, generation, volume, extent, length, digest and optional failure detail |
| `staging/REQUEST.v1` | Request ID and ticket. The payload is `staging/REQUEST.bin` |
| `receipts/REQUEST.intent.v1` and `receipts/REQUEST.delivery.v1` | Request ID, destination ID and ticket |
| `repair/OP.plan.v1` | Operation ID, tier, destination volume and archive epoch on the first row, followed by a source ticket |
| `repair/OP.receipt.v1` | Operation ID and tier on the first row, followed by source and destination ticket rows |

Extent fields are start and exclusive end. A ticket comprises key, generation, volume, extent, length and digest. Text state uses lowercase tier names. Missing empty catalog and queue snapshots represent an archive with no such entries yet. In `scripts/v1-roundtrip.sh`, the native writer creates a sealed volume, rolls the active writer, stops with an uncommitted tail on the next volume, and leaves unfinished retrievals. The script copies that state and reopens the copy using fresh native processes.
