use coldspool::{
    Asset, Config, Digest, Error, Fault, Id, Spool, Stop, Tier,
    catalog::{BackfillReport, RetentionPolicy, V1_POLICY},
    ingest::Input,
    retrieve::State,
    volume::{Drive, Layout, VolumeState},
};
use std::{
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        let number = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("coldspool-test-{}-{number}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn init(&self) -> Spool {
        Spool::init(&self.0, Config::default()).unwrap()
    }

    fn reopen(&self) -> Spool {
        Spool::open(&self.0).unwrap()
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
        tier: Tier::Standard,
        bytes: text.to_vec(),
    }
}
fn fault(point: Stop) -> Fault {
    Fault::at(point)
}
fn normal() -> Fault {
    Fault::default()
}

fn writer(spool: &Spool, name: &str, capacity: Option<u64>) -> Id {
    let volume = id(name);
    spool.create_volume(&volume, capacity).unwrap();
    spool.use_volume(&volume).unwrap();
    volume
}

fn append(spool: &Spool, volume: &Id, batch: &str, input: &[Input]) {
    spool
        .archive_batch_at(volume, &id(batch), input, 10, normal())
        .unwrap();
}

fn sealed(spool: &Spool, input: &[Input]) -> Id {
    let volume = writer(spool, "first", None);
    append(spool, &volume, "one", input);
    spool.seal_archive(&volume, normal()).unwrap();
    volume
}

#[test]
fn standard_sha256_matches_published_vectors_in_memory_and_streaming() {
    let cases = [
        (
            "",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
        (
            "abc",
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
        (
            "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
        ),
    ];
    for (input, expected) in cases {
        assert_eq!(Digest::of(input.as_bytes()).to_string(), expected);
        assert_eq!(
            Digest::read(input.as_bytes()).unwrap().0.to_string(),
            expected
        );
    }
    let bulk = vec![b'a'; 1_000_000];
    let (digest, bytes) = Digest::read(std::io::Cursor::new(&bulk)).unwrap();
    assert_eq!(
        digest.to_string(),
        "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
    );
    assert_eq!(bytes, 1_000_000);
}

#[test]
fn archive_visibility_is_seal_gated_and_sequential_positions_roundtrip() {
    let root = Root::new();
    let spool = root.init();
    let volume = writer(&spool, "first", None);
    let objects = [input("a", b"one"), input("b", b""), input("c", b"three")];
    let receipt = spool
        .archive_batch_at(&volume, &id("batch"), &objects, 123, normal())
        .unwrap();
    assert_eq!(receipt.records.len(), 3);
    assert_eq!(receipt.records[0].location.offset, Layout::HEADER_BYTES);
    assert_eq!(
        receipt.records[0].location.end,
        receipt.records[1].location.offset
    );
    assert_eq!(receipt.writes.media_syncs, 3);
    assert!(spool.catalog().unwrap().latest(&id("a")).is_err());
    let mut drive = Drive::new(id("drive"));
    assert!(drive.mount(&spool.media(), &volume).is_err());
    spool.seal_archive(&volume, normal()).unwrap();
    drop(spool);

    let spool = root.reopen();
    let catalog = spool.catalog().unwrap();
    let entry = catalog.latest(&id("a")).unwrap();
    assert_eq!(entry.archived_at, 123);
    assert_eq!(entry.retention().until, 123 + 90 * 86_400);
    let ticket = entry.ticket();
    assert!(drive.read(&ticket).is_err());
    drive.mount(&spool.media(), &volume).unwrap();
    assert_eq!(drive.read(&ticket).unwrap(), b"one");
    assert_eq!(
        drive
            .read(&catalog.latest(&id("b")).unwrap().ticket())
            .unwrap(),
        b""
    );
    assert_eq!(drive.trace().metrics().mounts, 1);
    assert_eq!(drive.trace().metrics().seeks, 1);
    assert_eq!(drive.trace().metrics().seek_bytes, Layout::HEADER_BYTES);
    assert_eq!(
        drive.trace().metrics().media_bytes,
        receipt.records[1].location.end - Layout::HEADER_BYTES
    );
    let retry = spool
        .archive_batch_at(&volume, &id("batch"), &objects, 999, normal())
        .unwrap();
    assert!(retry.already_committed);
    assert_eq!(retry.records, receipt.records);
}

#[test]
fn exact_capacity_accounts_for_footer_and_never_splits_a_batch() {
    let root = Root::new();
    let spool = root.init();
    let width = Layout::record_bytes(&id("large"), &id("batch"), 300).unwrap();
    let capacity = Layout::HEADER_BYTES + width + Layout::seal_bytes(1).unwrap();
    let volume = writer(&spool, "exact", Some(capacity));
    assert!(matches!(
        spool.archive_batch(
            &volume,
            &id("batch"),
            &[input("large", &[0; 301])],
            normal()
        ),
        Err(Error::Capacity { .. })
    ));
    assert_eq!(spool.media().info(&volume).unwrap().watermark.records, 0);
    append(&spool, &volume, "batch", &[input("large", &[1; 300])]);
    spool.seal_archive(&volume, normal()).unwrap();
    let info = spool.media().info(&volume).unwrap();
    assert_eq!(info.state(), VolumeState::Sealed);
    assert_eq!(info.physical_end, capacity);
}

#[test]
fn failed_append_and_seal_expose_separate_watermarks_and_explicit_discard() {
    let root = Root::new();
    let spool = root.init();
    let volume = writer(&spool, "first", None);
    append(&spool, &volume, "confirmed", &[input("a", b"one")]);
    let original = spool.media().info(&volume).unwrap().watermark.data_end;
    assert!(matches!(
        spool.archive_batch(
            &volume,
            &id("tail"),
            &[input("b", b"tail")],
            fault(Stop::AppendBody)
        ),
        Err(Error::Interrupted(Stop::AppendBody))
    ));
    drop(spool);

    let spool = root.reopen();
    let state = spool.inspect_volume(&volume).unwrap();
    assert_eq!(state.info.watermark.data_end, original);
    assert_eq!(state.tail.complete_frames, 1);
    assert!(state.tail.bytes > 4);
    assert!(spool.archive_receipt(&volume, &id("tail")).is_err());
    assert_eq!(spool.trim_volume(&volume).unwrap(), state.tail.bytes);
    assert_eq!(spool.trim_volume(&volume).unwrap(), 0);
    assert!(matches!(
        spool.seal_archive(&volume, fault(Stop::SealFooter)),
        Err(Error::Interrupted(Stop::SealFooter))
    ));
    assert_eq!(
        spool
            .inspect_volume(&volume)
            .unwrap()
            .tail
            .first_unclassified_offset,
        Some(original)
    );
    spool.trim_volume(&volume).unwrap();
    assert!(matches!(
        spool.seal_archive(&volume, fault(Stop::SealWatermark)),
        Err(Error::Interrupted(Stop::SealWatermark))
    ));
    assert_eq!(
        spool.inspect_volume(&volume).unwrap().unpublished_records,
        1
    );
    assert!(spool.catalog().unwrap().latest(&id("a")).is_err());
    assert_eq!(
        spool
            .seal_archive(&volume, normal())
            .unwrap()
            .newly_published,
        1
    );
    assert_eq!(
        spool
            .seal_archive(&volume, normal())
            .unwrap()
            .newly_published,
        0
    );
    assert!(spool.catalog().unwrap().latest(&id("b")).is_err());
}

#[test]
fn a_confirmed_append_survives_exit_before_the_caller_receives_its_receipt() {
    let root = Root::new();
    let spool = root.init();
    let volume = writer(&spool, "first", None);
    let objects = [input("a", b"valid")];
    assert!(matches!(
        spool.archive_batch(
            &volume,
            &id("batch"),
            &objects,
            fault(Stop::AppendWatermark)
        ),
        Err(Error::Interrupted(Stop::AppendWatermark))
    ));
    drop(spool);
    let spool = root.reopen();
    let retried = spool
        .archive_batch(&volume, &id("batch"), &objects, normal())
        .unwrap();
    assert!(retried.already_committed);
    assert_eq!(
        spool.archive_receipt(&volume, &id("batch")).unwrap(),
        retried.records
    );
    assert!(
        spool
            .archive_batch(&volume, &id("batch"), &[input("a", b"different")], normal())
            .is_err()
    );
}

#[test]
fn batch_priorities_and_preferred_locations_remain_pinned_across_reopen() {
    let root = Root::new();
    let spool = root.init();
    let first = sealed(&spool, &[input("a", b"old"), input("b", b"adjacent")]);
    spool
        .enqueue(&id("pinned"), &id("a"), &id("old-output"), Some(Tier::Bulk))
        .unwrap();
    let second = id("second");
    spool.roll_volume(&first, &second, None, normal()).unwrap();
    append(
        &spool,
        &second,
        "two",
        &[input("a", b"new"), input("c", b"second")],
    );
    spool.seal_archive(&second, normal()).unwrap();
    spool
        .enqueue(&id("c"), &id("c"), &id("c"), Some(Tier::Rush))
        .unwrap();
    spool
        .enqueue(&id("new"), &id("a"), &id("new"), Some(Tier::Rush))
        .unwrap();
    spool
        .enqueue(&id("same-volume"), &id("b"), &id("b"), Some(Tier::Bulk))
        .unwrap();
    drop(spool);

    let spool = root.reopen();
    let batch = spool.stage_pending(4, normal()).unwrap();
    assert_eq!(
        batch
            .results
            .iter()
            .map(|work| work.request.as_str())
            .collect::<Vec<_>>(),
        ["new", "c", "pinned", "same-volume"]
    );
    let trace = batch.trace.metrics();
    assert_eq!((trace.mounts, trace.switches, trace.seeks), (2, 1, 2));
    let old = spool.deliver(&id("pinned"), normal()).unwrap();
    let new = spool.deliver(&id("new"), normal()).unwrap();
    assert_eq!(
        (old.ticket.asset.generation, new.ticket.asset.generation),
        (1, 2)
    );
    assert_eq!(
        fs::read(spool.delivery_path(&old.destination)).unwrap(),
        b"old"
    );
    assert_eq!(
        fs::read(spool.delivery_path(&new.destination)).unwrap(),
        b"new"
    );
}

#[test]
fn interrupted_stage_and_delivery_are_idempotent_through_real_state_boundaries() {
    let root = Root::new();
    let spool = root.init();
    sealed(&spool, &[input("a", b"archive payload")]);
    spool.enqueue(&id("r"), &id("a"), &id("out"), None).unwrap();
    assert!(matches!(
        spool.stage_pending(1, fault(Stop::StageReceipt)),
        Err(Error::Interrupted(Stop::StageReceipt))
    ));
    drop(spool);
    let spool = root.reopen();
    assert_eq!(spool.request(&id("r")).unwrap().state, State::Pending);
    let resumed = spool.stage_pending(1, normal()).unwrap();
    assert_eq!(resumed.trace.metrics().mounts, 0);
    assert_eq!(resumed.results[0].state, State::Staged);
    assert!(matches!(
        spool.deliver(&id("r"), fault(Stop::DeliveryTemp)),
        Err(Error::Interrupted(Stop::DeliveryTemp))
    ));
    assert!(!spool.delivery_path(&id("out")).exists());
    assert!(spool.cancel(&id("r")).is_err());
    assert!(matches!(
        spool.deliver(&id("r"), fault(Stop::DeliveryRename)),
        Err(Error::Interrupted(Stop::DeliveryRename))
    ));
    assert!(spool.delivery_path(&id("out")).exists());
    assert!(spool.delivery_receipt(&id("r")).is_err());
    assert!(matches!(
        spool.deliver(&id("r"), fault(Stop::DeliveryReceipt)),
        Err(Error::Interrupted(Stop::DeliveryReceipt))
    ));
    drop(spool);
    let spool = root.reopen();
    let first = spool.delivery_receipt(&id("r")).unwrap();
    let resumed = spool.deliver(&id("r"), normal()).unwrap();
    assert_eq!(first, resumed);
    assert_eq!(spool.reclaim(&id("r")).unwrap(), 15);
    assert_eq!(spool.reclaim(&id("r")).unwrap(), 0);
    assert_eq!(spool.audit_delivery(&id("r")).unwrap(), first);
}

#[test]
fn externally_present_destination_is_not_claimed_even_if_bytes_match() {
    let root = Root::new();
    let spool = root.init();
    sealed(&spool, &[input("a", b"same")]);
    spool.enqueue(&id("r"), &id("a"), &id("out"), None).unwrap();
    assert!(
        spool
            .enqueue(&id("other"), &id("a"), &id("out"), None)
            .is_err()
    );
    spool.stage_pending(1, normal()).unwrap();
    fs::write(spool.delivery_path(&id("out")), b"same").unwrap();
    assert!(matches!(
        spool.deliver(&id("r"), normal()),
        Err(Error::Conflict(_))
    ));
    assert!(spool.delivery_receipt(&id("r")).is_err());
    assert_eq!(spool.request(&id("r")).unwrap().state, State::Staged);
}

#[test]
fn payload_damage_is_detected_and_a_good_volume_still_delivers() {
    let root = Root::new();
    let spool = root.init();
    let first = sealed(&spool, &[input("bad", b"first")]);
    let second = id("second");
    spool.roll_volume(&first, &second, None, normal()).unwrap();
    append(&spool, &second, "two", &[input("good", b"second")]);
    spool.seal_archive(&second, normal()).unwrap();
    let record = &spool.media().records(&first).unwrap()[0];
    let mut file = OpenOptions::new()
        .write(true)
        .open(spool.media().media_path(&first))
        .unwrap();
    file.seek(SeekFrom::Start(record.location.end - 1)).unwrap();
    file.write_all(b"!").unwrap();
    file.sync_all().unwrap();
    spool
        .enqueue(&id("bad"), &id("bad"), &id("bad"), None)
        .unwrap();
    spool
        .enqueue(&id("good"), &id("good"), &id("good"), None)
        .unwrap();
    let batch = spool.stage_pending(2, normal()).unwrap();
    assert_eq!(batch.failed(), 1);
    let State::Failed(error) = &batch.results[0].state else {
        panic!("expected checksum failure");
    };
    assert!(error.contains("payload checksum"));
    assert_eq!(batch.results[1].state, State::Staged);
    assert_eq!(batch.trace.metrics().switches, 1);
    assert_eq!(spool.verify_volume(&first).unwrap().issues.len(), 1);
    spool.deliver(&id("good"), normal()).unwrap();
    assert_eq!(
        fs::read(spool.delivery_path(&id("good"))).unwrap(),
        b"second"
    );
}

#[test]
fn rearchive_preserves_receipts_and_only_retires_after_pinned_reads() {
    let root = Root::new();
    let spool = root.init();
    let original = sealed(&spool, &[input("a", b"same bytes")]);
    let destination = id("copy");
    spool.create_volume(&destination, None).unwrap();
    spool
        .enqueue(&id("old"), &id("a"), &id("old"), None)
        .unwrap();
    let asset = Asset::new(id("a"), 1).unwrap();
    let op = id("move");
    assert!(matches!(
        spool.rearchive(&op, &asset, &destination, fault(Stop::RepairDestination)),
        Err(Error::Interrupted(Stop::RepairDestination))
    ));
    assert_eq!(
        spool
            .catalog()
            .unwrap()
            .at_generation(&asset)
            .unwrap()
            .preferred()
            .location
            .volume,
        original
    );
    assert_eq!(
        spool.retire_plan(&destination).unwrap().repairs,
        [op.clone()]
    );
    assert!(matches!(
        spool.rearchive(&op, &asset, &destination, fault(Stop::RepairPublish)),
        Err(Error::Interrupted(Stop::RepairPublish))
    ));
    drop(spool);

    let spool = root.reopen();
    let receipt = spool
        .rearchive(&op, &asset, &destination, normal())
        .unwrap();
    assert_eq!(receipt, spool.repair_receipt(&op).unwrap());
    assert_eq!(receipt.source.location.volume, original);
    assert_eq!(receipt.destination.location.volume, destination);
    assert_eq!(receipt.source.digest, receipt.destination.digest);
    assert!(!spool.retire_volume(&original).unwrap().can_retire());
    spool
        .enqueue(&id("new"), &id("a"), &id("new"), None)
        .unwrap();
    spool.stage_pending(2, normal()).unwrap();
    let old = spool.deliver(&id("old"), normal()).unwrap();
    let new = spool.deliver(&id("new"), normal()).unwrap();
    assert_eq!(old.ticket, receipt.source);
    assert_eq!(new.ticket, receipt.destination);
    assert!(spool.retire_volume(&original).unwrap().can_retire());
    assert!(spool.media().retired(&original).unwrap());
    assert!(!spool.retire_volume(&destination).unwrap().can_retire());
    assert_eq!(spool.audit_delivery(&id("old")).unwrap(), old);
}

#[test]
fn competing_open_is_rejected_until_lock_holder_exits() {
    let root = Root::new();
    let spool = root.init();
    assert!(matches!(Spool::open(&root.0), Err(Error::Busy)));
    drop(spool);
    assert!(Spool::open(&root.0).is_ok());
}

fn sealed_at(spool: &Spool, name: &str, inputs: &[Input], epoch: u64) -> Id {
    let volume = writer(spool, name, None);
    let batch = id(&format!("batch-{name}"));
    spool
        .archive_batch_at(&volume, &batch, inputs, epoch, normal())
        .unwrap();
    spool.seal_archive(&volume, normal()).unwrap();
    volume
}

#[test]
fn new_archives_carry_the_active_policy_version_and_its_actual_durations() {
    let root = Root::new();
    let spool = root.init();
    sealed_at(
        &spool,
        "v1vol",
        &[
            Input {
                key: id("rush-object"),
                tier: Tier::Rush,
                bytes: b"r".to_vec(),
            },
            input("std-object", b"s"),
        ],
        1_000,
    );
    let catalog = spool.catalog().unwrap();
    let entry = catalog.latest(&id("std-object")).unwrap();
    assert_eq!(entry.policy.as_str(), V1_POLICY);
    assert_eq!(entry.retain_days, 90);
    let retention = entry.retention();
    assert_eq!(retention.policy.as_str(), "v1");
    assert_eq!(retention.until, 1_000 + 90 * 86_400);

    spool
        .activate_policy(RetentionPolicy {
            id: id("v2"),
            active: false,
            rush_days: 7,
            standard_days: 60,
            bulk_days: 180,
        })
        .unwrap();
    let registry = spool.policies().unwrap();
    assert_eq!(registry.active_id(), id("v2"));
    assert_eq!(registry.policies().len(), 2);
    assert!(!registry.policies()[0].active);
    assert!(registry.policies()[1].active);

    let second = id("v2vol");
    spool.create_volume(&second, None).unwrap();
    spool.use_volume(&second).unwrap();
    spool
        .archive_batch_at(
            &second,
            &id("batch-v2"),
            &[input("std-object", b"second generation")],
            2_000,
            normal(),
        )
        .unwrap();
    spool.seal_archive(&second, normal()).unwrap();

    let catalog = spool.catalog().unwrap();
    let first = catalog
        .at_generation(&Asset::new(id("std-object"), 1).unwrap())
        .unwrap();
    let second_entry = catalog.latest(&id("std-object")).unwrap();
    assert_eq!(second_entry.asset.generation, 2);
    // Old generation keeps its original terms; the new one uses v2.
    assert_eq!(first.policy.as_str(), "v1");
    assert_eq!(first.retain_days, 90);
    assert_eq!(second_entry.policy.as_str(), "v2");
    assert_eq!(second_entry.retain_days, 60);
    assert_eq!(second_entry.retention().until, 2_000 + 60 * 86_400);
}

#[test]
fn activating_a_policy_requires_positive_bounded_durations_and_unique_versions() {
    let root = Root::new();
    let spool = root.init();
    let duplicate = RetentionPolicy {
        id: id("v1"),
        active: false,
        rush_days: 1,
        standard_days: 2,
        bulk_days: 3,
    };
    assert!(matches!(
        spool.activate_policy(duplicate),
        Err(Error::Conflict(_))
    ));
    let zero = RetentionPolicy {
        id: id("bad"),
        active: false,
        rush_days: 0,
        standard_days: 90,
        bulk_days: 365,
    };
    assert!(matches!(
        spool.activate_policy(zero),
        Err(Error::Invalid(_))
    ));
    let huge = RetentionPolicy {
        id: id("bad"),
        active: false,
        rush_days: 1,
        standard_days: 90,
        bulk_days: 365_001,
    };
    assert!(matches!(
        spool.activate_policy(huge),
        Err(Error::Invalid(_))
    ));
    // The failed activations left v1 active.
    assert_eq!(spool.policies().unwrap().active_id().as_str(), V1_POLICY);
}

#[test]
fn backfill_stamps_legacy_rows_without_changing_identity_or_tickets() {
    let root = Root::new();
    let spool = root.init();
    let volume = sealed_at(
        &spool,
        "old",
        &[input("a", b"one"), input("b", b"two")],
        10_000,
    );
    // Rewrite the catalog into the original ten-field v1 shape to simulate a
    // pre-versioning archive.
    let legacy_path = spool.path().join("catalog/objects.v1");
    let legacy = std::fs::read_to_string(&legacy_path).unwrap();
    let mut body_lines: Vec<String> = Vec::new();
    for line in legacy.lines() {
        if let Some(rest) = line.strip_prefix("A\t") {
            let mut fields: Vec<&str> = rest.split('\t').collect();
            assert_eq!(fields.len(), 12);
            fields.truncate(10);
            body_lines.push(format!("A\t{}", fields.join("\t")));
        } else if line.starts_with("M\t") {
            body_lines.push(line.to_owned());
        }
    }
    let body = body_lines.join("\n");
    let full = format!("COLD-SPOOL-CATALOG-V1\n{body}\n");
    let checksum = Digest::of(full.as_bytes());
    std::fs::write(&legacy_path, format!("{full}SHA256\t{checksum}\n")).unwrap();
    drop(spool);

    let spool = root.reopen();
    let catalog = spool.catalog().unwrap();
    let before = catalog.latest(&id("a")).unwrap();
    assert_eq!(before.policy.as_str(), V1_POLICY);
    assert_eq!(before.retain_days, 90);
    let ticket_before = before.ticket();
    let original_placement = before.original.clone();

    // A bounded run stops early and stays resumable.
    let first = spool.backfill_retention(1, normal()).unwrap();
    assert_eq!(
        first,
        BackfillReport {
            stamped: 1,
            scanned: 1,
            finished: false,
        }
    );
    assert!(spool.path().join("catalog/backfill.v1").exists());
    // The stamped row now persists explicit policy provenance.
    let text = std::fs::read_to_string(&legacy_path).unwrap();
    let stamped_row = text
        .lines()
        .find(|line| line.starts_with("A\t") && line.ends_with("\tv1\t90"))
        .unwrap();
    assert!(stamped_row.contains("\tv1\t90"));

    let resumed = spool.backfill_retention(usize::MAX, normal()).unwrap();
    // Cumulative stamp count covers both legacy entries; the second run only
    // visited the two entries remaining from the resumable cursor.
    assert_eq!(resumed.stamped, 2);
    assert_eq!(resumed.scanned, 2);
    assert_eq!(resumed.finished, true);
    assert!(!spool.path().join("catalog/backfill.v1").exists());

    // A rerun after completion changes nothing.
    let again = spool.backfill_retention(usize::MAX, normal()).unwrap();
    assert_eq!(again.stamped, 2);
    assert_eq!(again.scanned, 2);
    assert!(again.finished);

    let catalog = spool.catalog().unwrap();
    let after = catalog.latest(&id("a")).unwrap();
    assert_eq!(after.policy.as_str(), V1_POLICY);
    assert_eq!(after.retain_days, 90);
    assert_eq!(after.retention().until, 10_000 + 90 * 86_400);
    // Identity, placement and retrieval ticket are untouched.
    assert_eq!(after.original, original_placement);
    assert_eq!(after.ticket(), ticket_before);
    assert_eq!(after.asset, Asset::new(id("a"), 1).unwrap());
    let mut drive = Drive::new(id("drive-0"));
    drive.mount(&spool.media(), &volume).unwrap();
    assert_eq!(drive.read(&after.ticket()).unwrap(), b"one");
}

#[test]
fn interrupted_backfill_resumes_and_never_recomputes_newer_policy_entries() {
    let root = Root::new();
    let spool = root.init();
    sealed_at(
        &spool,
        "old",
        &[
            input("legacy-1", b"a"),
            input("legacy-2", b"b"),
            input("legacy-3", b"c"),
        ],
        5_000,
    );
    let catalog_path = spool.path().join("catalog/objects.v1");
    let strip = || {
        let text = std::fs::read_to_string(&catalog_path).unwrap();
        let mut body_lines: Vec<String> = Vec::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("A\t") {
                let mut fields: Vec<&str> = rest.split('\t').collect();
                fields.truncate(10);
                body_lines.push(format!("A\t{}", fields.join("\t")));
            } else if line.starts_with("M\t") {
                body_lines.push(line.to_owned());
            }
        }
        let body = body_lines.join("\n");
        let full = format!("COLD-SPOOL-CATALOG-V1\n{body}\n");
        let checksum = Digest::of(full.as_bytes());
        std::fs::write(&catalog_path, format!("{full}SHA256\t{checksum}\n")).unwrap();
    };
    strip();

    // Controlled stop after the first durable catalog batch. The journal was
    // written before the stamp, so resume restarts exactly on this entry and
    // its idempotent stamp does not double-count.
    let err = spool.backfill_retention(usize::MAX, fault(Stop::BackfillBatch));
    assert!(matches!(err, Err(Error::Interrupted(Stop::BackfillBatch))));
    let journal = spool
        .backfill_journal()
        .load()
        .unwrap()
        .expect("backfill journal persisted");
    assert_eq!(journal.stamped, 0);
    assert_eq!(journal.last_asset, Asset::new(id("legacy-1"), 1).unwrap());

    // While the backfill is paused, activate v2 and seal a new object. Its
    // provenance must survive the resumed backfill untouched.
    spool
        .activate_policy(RetentionPolicy {
            id: id("v2"),
            active: false,
            rush_days: 11,
            standard_days: 22,
            bulk_days: 33,
        })
        .unwrap();
    let fresh = id("fresh");
    spool.create_volume(&fresh, None).unwrap();
    spool.use_volume(&fresh).unwrap();
    spool
        .archive_batch_at(
            &fresh,
            &id("fresh-batch"),
            &[input("new-object", b"new")],
            6_000,
            normal(),
        )
        .unwrap();
    spool.seal_archive(&fresh, normal()).unwrap();

    let resumed = spool.backfill_retention(usize::MAX, normal()).unwrap();
    // All four catalog rows now carry explicit provenance: the three legacy
    // entries stamped by the backfill plus the v2 object sealed during pause.
    assert_eq!(resumed.stamped, 4);
    assert!(resumed.finished);

    let catalog = spool.catalog().unwrap();
    for name in ["legacy-1", "legacy-2", "legacy-3"] {
        let entry = catalog.latest(&id(name)).unwrap();
        assert_eq!(entry.policy.as_str(), V1_POLICY);
        assert_eq!(entry.retain_days, 90);
    }
    let new_entry = catalog.latest(&id("new-object")).unwrap();
    assert_eq!(new_entry.policy.as_str(), "v2");
    assert_eq!(new_entry.retain_days, 22);
    assert_eq!(new_entry.retention().until, 6_000 + 22 * 86_400);
}

#[test]
fn past_deadline_entries_remain_retrievable_and_keep_their_original_terms() {
    let root = Root::new();
    let spool = root.init();
    let volume = sealed_at(&spool, "old", &[input("a", b"data")], 1_000);
    let catalog = spool.catalog().unwrap();
    let entry = catalog.latest(&id("a")).unwrap();
    let retention = entry.retention();
    assert_eq!(
        retention.state_at(1_000 + 90 * 86_400 - 1),
        coldspool::catalog::RetentionState::Retained
    );
    assert_eq!(
        retention.state_at(1_000 + 90 * 86_400),
        coldspool::catalog::RetentionState::PastDeadline
    );

    spool
        .enqueue(&id("late"), &id("a"), &id("out"), None)
        .unwrap();
    spool.stage_pending(1, normal()).unwrap();
    let delivered = spool.deliver(&id("late"), normal()).unwrap();
    assert_eq!(delivered.ticket.location.volume, volume);
    assert_eq!(
        std::fs::read(spool.delivery_path(&id("out"))).unwrap(),
        b"data"
    );
}

#[test]
fn an_archive_without_a_policy_file_still_reads_as_v1() {
    let root = Root::new();
    let spool = root.init();
    sealed_at(&spool, "vol", &[input("a", b"x")], 100);
    std::fs::remove_file(spool.path().join("catalog/policies.v1")).unwrap();
    drop(spool);

    let spool = root.reopen();
    let registry = spool.policies().unwrap();
    assert_eq!(registry.active_id().as_str(), V1_POLICY);
    let catalog = spool.catalog().unwrap();
    let entry = catalog.latest(&id("a")).unwrap();
    assert_eq!(entry.retention().until, 100 + 90 * 86_400);
    // Sealing on the legacy archive stamps the built-in v1 policy.
    let next = id("next");
    spool.create_volume(&next, None).unwrap();
    spool.use_volume(&next).unwrap();
    spool
        .archive_batch_at(&next, &id("b2"), &[input("b", b"y")], 200, normal())
        .unwrap();
    spool.seal_archive(&next, normal()).unwrap();
    let catalog = spool.catalog().unwrap();
    let entry = catalog.latest(&id("b")).unwrap();
    assert_eq!(entry.policy.as_str(), V1_POLICY);
    assert_eq!(entry.retain_days, 90);
    drop(catalog);
    // Backfill works on the legacy archive and writes the journal there.
    let report = spool.backfill_retention(usize::MAX, normal()).unwrap();
    assert!(report.finished);
}

#[test]
fn rearchive_preserves_the_retention_provenance_of_the_entry() {
    let root = Root::new();
    let spool = root.init();
    spool
        .activate_policy(RetentionPolicy {
            id: id("v2"),
            active: false,
            rush_days: 7,
            standard_days: 60,
            bulk_days: 180,
        })
        .unwrap();
    let source = sealed_at(&spool, "src", &[input("a", b"same bytes")], 3_000);
    let destination = id("dst");
    spool.create_volume(&destination, None).unwrap();
    let asset = Asset::new(id("a"), 1).unwrap();
    spool
        .rearchive(&id("move"), &asset, &destination, normal())
        .unwrap();
    let catalog = spool.catalog().unwrap();
    let entry = catalog.at_generation(&asset).unwrap();
    assert_eq!(entry.policy.as_str(), "v2");
    assert_eq!(entry.retain_days, 60);
    assert_eq!(entry.original.location.volume, source);
    assert_eq!(entry.preferred().location.volume, destination);
    assert_eq!(entry.retention().until, 3_000 + 60 * 86_400);
}
