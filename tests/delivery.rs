use coldspool::{
    Config, Error, Fault, Id, Spool, Stop,
    delivery::{DeliveryRecord, FindingKind, Origin},
    ingest::Input,
    retrieve::State,
    volume::Location,
};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        let number = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coldspool-delivery-{}-{number}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn init(&self) -> Spool {
        Spool::init(&self.0, Config::default()).unwrap()
    }

    fn reopen(&self) -> Spool {
        Spool::open(&self.0).unwrap()
    }

    fn journal(&self) -> PathBuf {
        self.0.join("deliveries").join("journal.v2")
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn id(name: &str) -> Id {
    Id::new(name).unwrap()
}

fn input(key: &str, text: &[u8]) -> Input {
    Input {
        key: id(key),
        tier: coldspool::Tier::Standard,
        bytes: text.to_vec(),
    }
}

fn normal() -> Fault {
    Fault::default()
}

fn fault(point: Stop) -> Fault {
    Fault::at(point)
}

fn sealed_volume(spool: &Spool, objects: &[Input]) -> Id {
    let volume = id("vol");
    spool.create_volume(&volume, None).unwrap();
    spool.use_volume(&volume).unwrap();
    spool
        .archive_batch_at(&volume, &id("batch"), objects, 10, normal())
        .unwrap();
    spool.seal_archive(&volume, normal()).unwrap();
    volume
}

fn deliver_one(spool: &Spool, request: &str, key: &str, destination: &str) {
    spool
        .enqueue(&id(request), &id(key), &id(destination), None)
        .unwrap();
    spool.stage_pending(1, normal()).unwrap();
    spool.deliver(&id(request), normal()).unwrap();
}

#[test]
fn legacy_receipts_import_once_into_stable_dense_positions() {
    let root = Root::new();
    {
        let spool = root.init();
        sealed_volume(&spool, &[input("a", b"one"), input("b", b"two")]);
        deliver_one(&spool, "r1", "a", "out-1");
        deliver_one(&spool, "r2", "b", "out-2");
        // Native delivery seeds the log; the explicit migration must still treat every
        // confirmed legacy receipt as exactly-once and keep the positions it finds.
    }

    let spool = root.reopen();
    let first = spool.import_legacy_deliveries(normal()).unwrap();
    assert!(first.imported + first.already == 2, "{first:?}");
    assert!(first.complete);

    let records = spool.delivery_records().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].position, 1);
    assert_eq!(records[1].position, 2);
    // Stable order follows the durable retrieve queue sequence.
    assert_eq!(records[0].request, id("r1"));
    assert_eq!(records[1].request, id("r2"));
    // Original request, destination, generation and media location survive.
    assert_eq!(records[0].destination, id("out-1"));
    assert_eq!(records[0].ticket.asset.key, id("a"));
    assert_eq!(records[0].ticket.asset.generation, 1);
    assert_eq!(records[0].ticket.location.volume, id("vol"));

    // Exactly-once: a second import assigns nothing and keeps positions stable.
    let again = spool.import_legacy_deliveries(normal()).unwrap();
    assert_eq!(again.imported, 0);
    assert_eq!(again.already, 2);
    let same = spool.delivery_records().unwrap();
    assert_eq!(same, records);
}

#[test]
fn import_resumes_from_the_confirmed_boundary_after_interruption() {
    let root = Root::new();
    {
        let spool = root.init();
        sealed_volume(
            &spool,
            &[input("a", b"one"), input("b", b"two"), input("c", b"three")],
        );
        deliver_one(&spool, "r1", "a", "out-1");
        deliver_one(&spool, "r2", "b", "out-2");
        deliver_one(&spool, "r3", "c", "out-3");
        // Reset to a pristine pre-migration state: keep the confirmed v1 receipts but
        // remove the journal and import boundary that live delivery created.
        fs::remove_dir_all(root.0.join("deliveries")).unwrap();
    }

    // Stop after the first journal row is durable but before the boundary records it.
    let spool = root.reopen();
    let interrupted = spool.import_legacy_deliveries(fault(Stop::ImportRow));
    assert!(matches!(
        interrupted,
        Err(Error::Interrupted(Stop::ImportRow))
    ));
    drop(spool);

    let spool = root.reopen();
    let status = spool.delivery_status().unwrap();
    assert_eq!(status.legacy_pending, 3);
    assert!(!status.import_complete);
    let report = spool.import_legacy_deliveries(normal()).unwrap();
    // The controlled stop fired before the first row, so all three import on resume.
    assert_eq!(report.already, 0);
    assert_eq!(report.imported, 3);
    assert!(report.complete);

    let records = spool.delivery_records().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.position)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(
        records
            .iter()
            .map(|record| record.request.as_str())
            .collect::<Vec<_>>(),
        ["r1", "r2", "r3"]
    );
}

#[test]
fn import_resumes_when_the_boundary_lags_a_durable_journal_row() {
    let root = Root::new();
    {
        let spool = root.init();
        sealed_volume(
            &spool,
            &[input("a", b"one"), input("b", b"two"), input("c", b"three")],
        );
        deliver_one(&spool, "r1", "a", "out-1");
        deliver_one(&spool, "r2", "b", "out-2");
        deliver_one(&spool, "r3", "c", "out-3");
        fs::remove_dir_all(root.0.join("deliveries")).unwrap();
    }

    // The first row reaches the journal and syncs, then the boundary write is interrupted.
    let spool = root.reopen();
    let interrupted = spool.import_legacy_deliveries(fault(Stop::ImportState));
    assert!(matches!(
        interrupted,
        Err(Error::Interrupted(Stop::ImportState))
    ));
    drop(spool);

    let spool = root.reopen();
    // One durable row is visible even though the boundary never recorded it.
    assert_eq!(spool.delivery_records().unwrap().len(), 1);
    let report = spool.import_legacy_deliveries(normal()).unwrap();
    // Resume claims the durable row through the boundary instead of renumbering it.
    assert_eq!(report.already, 1);
    assert_eq!(report.imported, 2);
    let records = spool.delivery_records().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.position)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(
        records
            .iter()
            .map(|record| record.request.as_str())
            .collect::<Vec<_>>(),
        ["r1", "r2", "r3"]
    );
    // Repeating the migration is a no-op and keeps every position stable.
    let again = spool.import_legacy_deliveries(normal()).unwrap();
    assert_eq!(again.imported, 0);
    assert_eq!(again.already, 3);
}

#[test]
fn position_replay_is_incremental_and_redelivers_nothing() {
    let root = Root::new();
    {
        let spool = root.init();
        sealed_volume(&spool, &[input("a", b"one"), input("b", b"two")]);
        deliver_one(&spool, "r1", "a", "out-1");
        deliver_one(&spool, "r2", "b", "out-2");
        fs::remove_dir_all(root.0.join("deliveries")).unwrap();
    }
    let spool = root.reopen();
    spool.import_legacy_deliveries(normal()).unwrap();

    // A consumer saves its position and rereads only newer records.
    let first: Vec<u64> = spool
        .replay_deliveries(0)
        .unwrap()
        .iter()
        .map(|record| record.position)
        .collect();
    assert_eq!(first, [1, 2]);
    let saved = 2;
    assert!(spool.replay_deliveries(saved).unwrap().is_empty());
    assert_eq!(spool.delivery_at(1).unwrap().request, id("r1"));
    drop(spool);

    // A new delivery joins the same log at the next position.
    let spool2 = root.reopen();
    let volume = id("vol2");
    spool2
        .roll_volume(&id("vol"), &volume, None, normal())
        .unwrap();
    spool2
        .archive_batch_at(
            &volume,
            &id("next"),
            &[input("a", b"second generation")],
            11,
            normal(),
        )
        .unwrap();
    spool2.seal_archive(&volume, normal()).unwrap();
    deliver_one(&spool2, "r3", "a", "out-3");

    let records = spool2.delivery_records().unwrap();
    assert_eq!(records.len(), 3);
    let native = records.last().unwrap();
    assert_eq!(native.position, 3);
    assert_eq!(native.origin, Origin::Native);
    assert_eq!(native.ticket.asset.generation, 2);
    assert_eq!(native.ticket.location.volume, volume);

    let delta = spool2.replay_deliveries(saved).unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].request, id("r3"));

    // Replaying and redelivering never rewrites the output file or duplicates a record.
    let before = fs::read(spool2.delivery_path(&id("out-3"))).unwrap();
    let repeated = spool2.deliver(&id("r3"), normal()).unwrap();
    assert_eq!(repeated.request, id("r3"));
    let after = fs::read(spool2.delivery_path(&id("out-3"))).unwrap();
    assert_eq!(before, after);
    assert_eq!(spool2.delivery_records().unwrap().len(), 3);
}

#[test]
fn reconcile_reports_catalog_and_artifact_mismatches() {
    let root = Root::new();
    let spool = root.init();
    sealed_volume(&spool, &[input("a", b"original bytes")]);
    deliver_one(&spool, "r1", "a", "out-1");
    spool.import_legacy_deliveries(normal()).unwrap();

    // Healthy baseline: no findings.
    let clean = spool.reconcile_deliveries().unwrap();
    assert_eq!(clean.inconsistent(), 0);

    // Corrupt the final delivered bytes: artifact mismatch only.
    let output = spool.delivery_path(&id("out-1"));
    fs::write(&output, b"tampered bytes!!").unwrap();
    let report = spool.reconcile_deliveries().unwrap();
    let artifact: Vec<_> = report
        .findings
        .iter()
        .filter(|finding| {
            finding.kind == FindingKind::ArtifactMismatch && finding.subject == id("r1")
        })
        .collect();
    assert_eq!(artifact.len(), 1);
    fs::write(&output, b"original bytes").unwrap();

    // Tamper the journal's recorded digest but keep the row self-checksum valid: the row
    // parses, yet no longer matches the archived generation in the catalog.
    let journal = root.journal();
    let text = fs::read_to_string(&journal).unwrap();
    let mut lines: Vec<String> = text.split('\n').map(str::to_owned).collect();
    let row = lines.get_mut(1).unwrap();
    let mut parts: Vec<String> = row.split('\t').map(str::to_owned).collect();
    let digest_index = parts.len() - 2;
    parts[digest_index] = "0".repeat(64);
    let body = parts[..parts.len() - 1].join("\t");
    *parts.last_mut().unwrap() = coldspool::Digest::of(body.as_bytes()).to_string();
    *row = parts.join("\t");
    fs::write(&journal, lines.join("\n")).unwrap();

    let report = spool.reconcile_deliveries().unwrap();
    assert!(
        report
            .findings
            .iter()
            .any(|finding| finding.kind == FindingKind::CatalogMismatch
                && finding.subject == id("r1"))
    );
    // The bytes on disk are the genuine payload, which the forged digest now rejects.
    assert!(
        report
            .findings
            .iter()
            .any(|finding| finding.kind == FindingKind::ArtifactMismatch)
    );
}

#[test]
fn reconcile_flags_unimported_legacy_and_unowned_destination() {
    let root = Root::new();
    let spool = root.init();
    sealed_volume(&spool, &[input("a", b"one"), input("b", b"two")]);
    deliver_one(&spool, "r1", "a", "out-1");
    deliver_one(&spool, "r2", "b", "out-2");
    spool.import_legacy_deliveries(normal()).unwrap();

    // A new structurally valid confirmed v1 receipt appearing after import is reported.
    let extra = root.0.join("receipts").join("ghost.delivery.v1");
    let existing = root.0.join("receipts").join("r1.delivery.v1");
    let text = fs::read_to_string(&existing).unwrap();
    let mut lines: Vec<String> = text.split('\n').map(str::to_owned).collect();
    // Header, single data row "request\tdestination\tticket", then SHA256 row.
    let row_index = 1;
    let mut fields: Vec<String> = lines[row_index].split('\t').map(str::to_owned).collect();
    fields[0] = "ghost".to_owned();
    fields[1] = "ghost-out".to_owned();
    let body = format!("{}\n{}\n", lines[0], fields.join("\t"));
    let checksum = coldspool::Digest::of(body.as_bytes()).to_string();
    lines[row_index] = fields.join("\t");
    let rebuilt = format!("{body}SHA256\t{checksum}\n");
    fs::write(&extra, rebuilt).unwrap();

    let report = spool.reconcile_deliveries().unwrap();
    assert!(
        report
            .findings
            .iter()
            .any(|finding| finding.kind == FindingKind::LegacyNotImported
                && finding.subject == id("ghost"))
    );

    // A delivered file with no journal record is unowned.
    fs::write(spool.delivery_path(&id("stray")), b"stray").unwrap();
    let report = spool.reconcile_deliveries().unwrap();
    assert!(
        report
            .findings
            .iter()
            .any(|finding| finding.kind == FindingKind::UnownedDestination
                && finding.subject == id("stray"))
    );
}

#[test]
fn torn_journal_tail_is_truncated_and_the_confirmed_prefix_kept() {
    let root = Root::new();
    let spool = root.init();
    sealed_volume(&spool, &[input("a", b"one"), input("b", b"two")]);
    deliver_one(&spool, "r1", "a", "out-1");
    spool.import_legacy_deliveries(normal()).unwrap();
    let position_one = spool.delivery_at(1).unwrap();
    drop(spool);

    // Append a partial, unchecksummed row to simulate a crash mid-append.
    let journal = root.journal();
    let mut file = OpenOptions::new().append(true).open(&journal).unwrap();
    file.write_all(b"2\tN\tpartial").unwrap();
    file.sync_all().unwrap();
    drop(file);

    let spool = root.reopen();
    // The confirmed prefix still reads, and the tail is repaired on access.
    let records = spool.delivery_records().unwrap();
    assert_eq!(records, vec![position_one]);
    assert_eq!(spool.delivery_status().unwrap().next_position, 2);

    // A subsequent native delivery reuses position 2 rather than colliding.
    deliver_one(&spool, "r2", "b", "out-2");
    let records = spool.delivery_records().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].position, 2);
    assert_eq!(records[1].request, id("r2"));
}

#[test]
fn native_delivery_drains_pending_legacy_receipts_first() {
    let root = Root::new();
    {
        let spool = root.init();
        sealed_volume(&spool, &[input("a", b"one"), input("b", b"two")]);
        deliver_one(&spool, "legacy-1", "a", "out-1");
        fs::remove_dir_all(root.0.join("deliveries")).unwrap();
    }

    // No explicit import: the first fresh delivery performs the catch-up inline.
    let spool = root.reopen();
    deliver_one(&spool, "new-1", "b", "out-2");
    let records = spool.delivery_records().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].origin, Origin::Legacy);
    assert_eq!(records[0].request, id("legacy-1"));
    assert_eq!(records[1].origin, Origin::Native);
    assert_eq!(records[1].request, id("new-1"));
    assert!(spool.delivery_status().unwrap().import_complete);
}

#[test]
fn delivered_queue_state_and_v1_receipts_remain_compatible() {
    let root = Root::new();
    let spool = root.init();
    sealed_volume(&spool, &[input("a", b"one")]);
    deliver_one(&spool, "r1", "a", "out-1");
    spool.import_legacy_deliveries(normal()).unwrap();

    // The original v1 receipt and queue state remain authoritative and readable.
    let receipt = spool.delivery_receipt(&id("r1")).unwrap();
    assert_eq!(receipt.destination, id("out-1"));
    assert_eq!(spool.request(&id("r1")).unwrap().state, State::Delivered);
    let audited = spool.audit_delivery(&id("r1")).unwrap();
    assert_eq!(audited, receipt);

    let record: &DeliveryRecord = &spool.delivery_records().unwrap()[0];
    assert_eq!(record.ticket, receipt.ticket);
    // Reclaim still works and does not disturb the journal.
    assert!(spool.reclaim(&id("r1")).unwrap() > 0);
    assert_eq!(spool.delivery_records().unwrap().len(), 1);
}

#[test]
fn unreadable_legacy_receipt_is_reported_and_does_not_block_others() {
    let root = Root::new();
    {
        let spool = root.init();
        sealed_volume(&spool, &[input("a", b"one"), input("b", b"two")]);
        deliver_one(&spool, "r1", "a", "out-1");
        deliver_one(&spool, "r2", "b", "out-2");
        fs::remove_dir_all(root.0.join("deliveries")).unwrap();
    }

    let bad = root.0.join("receipts").join("broken.delivery.v1");
    fs::write(&bad, "COLD-SPOOL-DELIVERY-V1\nnot-a-valid-row\n").unwrap();

    let spool = root.reopen();
    let report = spool.import_legacy_deliveries(normal()).unwrap();
    assert_eq!(report.unreadable, vec![id("broken")]);
    assert!(!report.complete);
    assert_eq!(report.imported, 2);
    // Re-running keeps retrying the unreadable receipt rather than marking it done.
    let again = spool.import_legacy_deliveries(normal()).unwrap();
    assert_eq!(again.unreadable, vec![id("broken")]);
    assert_eq!(again.imported, 0);

    let reconcile = spool.reconcile_deliveries().unwrap();
    assert!(
        reconcile
            .findings
            .iter()
            .any(|finding| finding.kind == FindingKind::LegacyUnreadable
                && finding.subject == id("broken"))
    );

    // Keep the Location type in the test's vocabulary for future placement assertions.
    let _ = Location::new(id("v"), 512, 600);
}
