use coldspool::{
    Asset, Config, Digest, Error, Fault, Id, Spool, Stop, Tier,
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

// --- Spanned batches ---------------------------------------------------------

fn capacity_for(keys: &[(&str, usize)]) -> u64 {
    // Exact capacity for `keys` in one batch on one volume, including seal.
    let batch = id("batch");
    let mut total = Layout::HEADER_BYTES;
    for (key, size) in keys {
        total += Layout::record_bytes(&id(key), &batch, *size as u64).unwrap();
    }
    total + Layout::seal_bytes(keys.len() as u64).unwrap()
}

fn sequence(spool: &Spool, names: &[&str], capacity: u64) -> Vec<Id> {
    names
        .iter()
        .map(|name| {
            let volume = id(name);
            spool.create_volume(&volume, Some(capacity)).unwrap();
            volume
        })
        .collect()
}

#[test]
fn spanned_batch_fills_each_volume_and_reports_actual_positions() {
    let root = Root::new();
    let spool = root.init();
    // Each object is 40 bytes; two fit per 512-byte volume together with the
    // seal index, so a three-object batch spans two volumes.
    let volumes = sequence(&spool, &["A", "B", "C"], 512);
    let objects = [
        input("a", &[1; 40]),
        input("b", &[2; 40]),
        input("c", &[3; 40]),
    ];
    let receipt = spool
        .spanned_archive_batch_at(&volumes, &id("batch"), &objects, 7, normal())
        .unwrap();
    assert_eq!(receipt.objects.len(), 3);
    assert_eq!(receipt.objects[0].volume, id("A"));
    assert_eq!(receipt.objects[1].volume, id("A"));
    assert_eq!(receipt.objects[2].volume, id("B"));
    assert!(!receipt.already_committed);
    // Data and seal index both fit; nothing crossed a volume boundary.
    for (index, object) in receipt.objects.iter().enumerate() {
        assert!(object.location.end <= 512);
        if index > 0 && object.volume == receipt.objects[index - 1].volume {
            assert!(object.location.offset >= receipt.objects[index - 1].location.end);
        } else if index > 0 {
            assert_eq!(object.location.offset, Layout::HEADER_BYTES);
        }
        assert_eq!(object.generation, 1);
    }
    // Used volumes are sealed; the unused third volume is untouched.
    assert_eq!(
        spool.media().info(&id("A")).unwrap().state(),
        VolumeState::Sealed
    );
    assert_eq!(
        spool.media().info(&id("B")).unwrap().state(),
        VolumeState::Sealed
    );
    assert_eq!(
        spool.media().info(&id("C")).unwrap().state(),
        VolumeState::Open
    );
    // Sealing published every object to the catalog.
    let catalog = spool.catalog().unwrap();
    for key in ["a", "b", "c"] {
        let entry = catalog.latest(&id(key)).unwrap();
        assert_eq!(
            entry.preferred().location.volume,
            receipt.objects[key_index(key)].volume
        );
    }
    // Every receipt object reads back from its recorded position.
    assert_eq!(spool.verify_spanned_receipt(&id("batch")).unwrap(), 3);
}

fn key_index(key: &str) -> usize {
    match key {
        "a" => 0,
        "b" => 1,
        _ => 2,
    }
}

#[test]
fn spanned_resume_keeps_confirmed_prefix_and_rejects_changed_input() {
    let root = Root::new();
    let spool = root.init();
    let volumes = sequence(&spool, &["A", "B", "C"], 512);
    let objects = [
        input("a", &[1; 40]),
        input("b", &[2; 40]),
        input("c", &[3; 40]),
    ];
    assert!(matches!(
        spool.spanned_archive_batch_at(
            &volumes,
            &id("batch"),
            &objects,
            7,
            fault(Stop::AppendWatermark)
        ),
        Err(Error::Interrupted(Stop::AppendWatermark))
    ));
    let prefix = spool.media().records(&volumes[0]).unwrap();
    assert_eq!(prefix.len(), 1);
    let prefix_record = prefix[0].clone();
    drop(spool);

    let spool = root.reopen();
    // A changed object is refused before any further bytes are written.
    let mut changed = objects.clone();
    changed[1] = input("b", &[9; 40]);
    assert!(matches!(
        spool.spanned_archive_batch_at(&volumes, &id("batch"), &changed, 7, normal()),
        Err(Error::Conflict(_))
    ));
    assert_eq!(
        spool.media().records(&volumes[0]).unwrap(),
        [prefix_record.clone()]
    );
    // Re-submitting the same batch resumes and keeps the confirmed position.
    let receipt = spool
        .spanned_archive_batch_at(&volumes, &id("batch"), &objects, 7, normal())
        .unwrap();
    assert_eq!(receipt.objects[0].location, prefix_record.location);
    assert_eq!(
        receipt.objects[0].generation,
        prefix_record.asset.generation
    );
    assert_eq!(
        spool.media().records(&volumes[0]).unwrap()[0],
        prefix_record
    );
    // Repeating the completed batch returns the stored receipt verbatim.
    let again = spool
        .spanned_archive_batch_at(&volumes, &id("batch"), &objects, 7, normal())
        .unwrap();
    assert!(again.already_committed);
    assert_eq!(again.objects, receipt.objects);
    // Re-submitting different inputs after completion is rejected.
    assert!(matches!(
        spool.spanned_archive_batch_at(&volumes, &id("batch"), &changed, 7, normal()),
        Err(Error::Conflict(_))
    ));
}

#[test]
fn spanned_batch_rejects_a_sequence_that_does_not_fit() {
    let root = Root::new();
    let spool = root.init();
    let volumes = sequence(&spool, &["A"], 512);
    let objects = [input("big", &[1; 400])];
    // 400 payload bytes on one 512-byte volume cannot also hold header+seal.
    assert!(matches!(
        spool.spanned_archive_batch_at(&volumes, &id("batch"), &objects, 7, normal()),
        Err(Error::Capacity { .. })
    ));
    assert_eq!(spool.media().info(&id("A")).unwrap().watermark.records, 0);
}

#[test]
fn spanned_batch_seals_a_partial_prefix_volume_before_advancing() {
    let root = Root::new();
    let spool = root.init();
    let volumes = sequence(&spool, &["A", "B"], 512);
    let objects = [
        input("a", &[1; 40]),
        input("b", &[2; 40]),
        input("c", &[3; 40]),
    ];
    // Catalog publication of a full volume is interrupted after the seal; the
    // resume path must republish it and then continue onto the next volume.
    assert!(matches!(
        spool.spanned_archive_batch_at(
            &volumes,
            &id("batch"),
            &objects,
            7,
            fault(Stop::CatalogPublish)
        ),
        Err(Error::Interrupted(Stop::CatalogPublish))
    ));
    let receipt = spool
        .spanned_archive_batch_at(&volumes, &id("batch"), &objects, 7, normal())
        .unwrap();
    assert_eq!(receipt.objects[2].volume, id("B"));
    assert_eq!(
        spool.media().info(&id("A")).unwrap().state(),
        VolumeState::Sealed
    );
    assert_eq!(
        spool.media().info(&id("B")).unwrap().state(),
        VolumeState::Sealed
    );
    assert_eq!(spool.catalog().unwrap().entries().count(), 3);
}

#[test]
fn spanned_batch_packs_exactly_when_the_seal_index_fits_and_spills_one_byte_over() {
    let root = Root::new();
    let spool = root.init();
    // Two 40-byte objects exactly fill one volume once the index for two
    // records is reserved. A third object must spill to the next volume.
    let two = capacity_for(&[("a", 120), ("b", 120)]);
    let two_volumes = sequence(&spool, &["E1", "E2"], two);
    let batch = id("exact");
    let objects = [input("a", &[1; 120]), input("b", &[2; 120])];
    let receipt = spool
        .spanned_archive_batch_at(&two_volumes, &batch, &objects, 5, normal())
        .unwrap();
    assert_eq!(receipt.objects[1].volume, id("E1"));
    let used = spool.media().info(&id("E1")).unwrap();
    assert_eq!(used.state(), VolumeState::Sealed);
    assert_eq!(used.physical_end, two);
    // The second volume exactly fits the same batch and stays unused for two.
    assert_eq!(
        spool.media().info(&id("E2")).unwrap().state(),
        VolumeState::Open
    );

    // One byte less than a full two-object volume forces the second object out.
    let tight = two - 1;
    let root = Root::new();
    let spool = root.init();
    let names = ["T1", "T2"];
    let volumes = sequence(&spool, &names, tight);
    let receipt = spool
        .spanned_archive_batch_at(&volumes, &batch, &objects, 5, normal())
        .unwrap();
    assert_eq!(receipt.objects[0].volume, id("T1"));
    assert_eq!(receipt.objects[1].volume, id("T2"));
    // Distinct keys mean both objects commit even though each volume holds one.
    assert_eq!(receipt.objects[0].generation, 1);
    assert_eq!(receipt.objects[1].generation, 1);
}

#[test]
fn spanned_resume_publishes_a_sealed_but_unpublished_final_volume() {
    let root = Root::new();
    let spool = root.init();
    let volumes = sequence(&spool, &["A", "B"], 512);
    let objects = [input("a", &[1; 40]), input("b", &[2; 40])];
    let batch = id("final");
    // The media seal completes but the watermark update (and thus publication)
    // is interrupted, leaving the last used volume sealed but unseen.
    assert!(matches!(
        spool.spanned_archive_batch_at(&volumes, &batch, &objects, 9, fault(Stop::SealWatermark)),
        Err(Error::Interrupted(Stop::SealWatermark))
    ));
    // Media is sealed, yet nothing is in the catalog.
    assert_eq!(
        spool.media().info(&id("A")).unwrap().state(),
        VolumeState::Sealed
    );
    assert_eq!(spool.catalog().unwrap().entries().count(), 0);
    // Resuming must publish the sealed records before writing the receipt.
    let receipt = spool
        .spanned_archive_batch_at(&volumes, &batch, &objects, 9, normal())
        .unwrap();
    assert_eq!(spool.catalog().unwrap().entries().count(), 2);
    assert_eq!(
        spool.catalog().unwrap().latest(&id("a")).unwrap().asset,
        Asset::new(id("a"), 1).unwrap()
    );
    assert_eq!(receipt.objects.len(), 2);
    assert_eq!(spool.verify_spanned_receipt(&batch).unwrap(), 2);
}
