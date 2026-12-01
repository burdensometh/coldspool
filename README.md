# ColdSpool

ColdSpool archives immutable object generations onto file-backed sequential volumes. A single write position grows by append. Sealing writes an extent index, then publishes the archive catalog. A separate single-drive scheduler pins a generation and physical extent when it accepts a retrieval request. It stages verified bytes and publishes them with a durable delivery receipt.

## Build and run

Requires a Linux filesystem and Rust 1.90 or newer. There are no Cargo dependencies.

```sh
cargo build --release --offline --locked
cargo test --offline --locked --all-targets
target/release/coldspool --help
bash scripts/demo.sh "$PWD/target/release/coldspool" /tmp/coldspool-demo
bash scripts/v1-roundtrip.sh "$PWD/target/release/coldspool" /tmp/coldspool-v1
bash scripts/delivery-migration.sh "$PWD/target/release/coldspool" /tmp/coldspool-migration
bash scripts/benchmark.sh "$PWD/target/release/coldspool" /tmp/coldspool-bench
```

Pass a new work directory to each script. Commands share an archive through `--root`, which defaults to `./spool`. The library exports `Spool`, `Drive`, and typed catalog, ingest, retrieval, staging and repair results.

```sh
coldspool --root /tmp/archive init
coldspool --root /tmp/archive volume create A
coldspool --root /tmp/archive volume use A
coldspool --root /tmp/archive archive A batch-1 report=./report.bin
coldspool --root /tmp/archive volume seal A
coldspool --root /tmp/archive retrieve enqueue req-1 report out-1 --tier rush
coldspool --root /tmp/archive retrieve run --trace
coldspool --root /tmp/archive retrieve deliver req-1
coldspool --root /tmp/archive retrieve audit req-1
```

Delivery is at `/tmp/archive/delivered/out-1.bin`. A later generation leaves existing request tickets pinned. By default a new request uses the object's latest sealed generation and its archive tier. Priority is rush, standard, then bulk. Within a tier, volumes are grouped by the earliest queued member and each volume's reads are sorted by media offset. Each batch starts a fresh drive session. Trace events show each data seek and successful physical read, including reads whose payload checksum then failed. Index bytes read when mounting are reported separately. Retention dates are advisory and use the archive timestamp with v1 tier durations of 30, 90 and 365 days, respectively.

## Delivery records and v1 receipt migration

Per-request v1 delivery receipts under `receipts/` stay the durable proof of each publication. A new append-only log at `deliveries/journal.v2` gives every delivery a stable, dense one-based position that supports incremental replay. Each row carries the original request, destination, pinned object generation, media location (volume and extent), length and digest, and is individually checksummed.

- `delivery import` migrates every confirmed v1 receipt exactly once. Receipts are ordered by their durable retrieve queue sequence and assigned stable positions; the `deliveries/import.v2` boundary records what is already placed, so an interrupted migration resumes from the confirmed boundary without renumbering. Structurally unreadable receipts are reported and retried rather than marked done.
- New deliveries enter the same log automatically. Pending legacy receipts are drained first so historical deliveries keep the lower positions; the current delivery is always recorded as a native row. Re-delivering an existing request returns its record and rewrites neither the output file nor the journal.
- `delivery log [--after POSITION]` is the read-only incremental replay. A consumer saves the last position it saw and rereads only newer records; this never writes a delivered file or triggers a delivery. `delivery status` reports the next position and migration progress.
- `delivery reconcile` performs offline verification of every confirmed delivery against the sealed catalog (generation and media placement) and the final delivered bytes (digest and length), and writes the findings to `deliveries/reconcile.v2`. It exits non-zero when any credential disagrees with the catalog or the finished artifact. A torn final journal row from a crashed append is truncated back to the validated prefix on the next open.

See the [v1 and v2 formats](FORMAT.md) for the exact journal, import boundary and reconciliation layouts.

## Recovery and bounded effects

- An archive batch is confined to the current writer. Repeating its identifier on that volume with the same inputs recovers the committed receipt. Opening the next writer requires publishing all sealed records on the previous writer. Have `volume roll A B` seal A and activate B.
- `repair inventory` reports unpublished frames, physical tails, and unfinished requests and repairs. `repair trim V` explicitly discards bytes past the watermark on an open volume. Retry `volume seal V` after an interrupted catalog publication.
- `repair audit` correlates sealed placements and the persisted queue, staging and delivery state after a reopen. It reports recoverable boundaries separately from inconsistent state. Use `repair verify V` to read a volume's payloads.
- `retrieve run` stages accepted requests. `retrieve deliver` uses the staged request's reserved destination and refuses files that already exist without a matching delivery intent. `retrieve retry` requeues a media failure with its original ticket. Terminal request staging may be reclaimed while retaining receipts.
- `repair verify` checks sealed indexes, bytes and catalog relationships. `repair rearchive` copies one verified generation to a dedicated empty volume, seals and reads it back, then updates the preferred location. Earlier locations remain in history. `repair retire` logically retires a sealed volume with neither preferred locations nor outstanding retrievals or repair intents; the media file is retained.
- `fault-points` lists controlled test boundaries. Supply `--stop POINT` on a matching operation. It returns exit 75 after the specified durable step, so a new process can examine and resume the archive. Usage errors exit 2, lock contention exits 73, and operational errors exit 1. Root-level locking serializes archive processes. Keep the root under the archive owner's control and use a local filesystem that supports file locks, durable directory sync and atomic same-directory rename.

The [v1 format](FORMAT.md) documents media bytes, state snapshots and the original writer-to-reader fixture flow.
