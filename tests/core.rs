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
fn replicate_adds_a_second_sealed_placement_without_a_new_generation() {
    let root = Root::new();
    let spool = root.init();
    let original = sealed(&spool, &[input("a", b"same bytes")]);
    let replica_volume = id("copy");
    spool.create_volume(&replica_volume, None).unwrap();
    let asset = Asset::new(id("a"), 1).unwrap();
    let op = id("replica");

    let receipt = spool
        .replicate(&op, &asset, &replica_volume, normal())
        .unwrap();
    assert_eq!(receipt.kind, coldspool::repair::RepairKind::Replica);
    assert_eq!(receipt.source.location.volume, original);
    assert_eq!(receipt.destination.location.volume, replica_volume);
    assert_eq!(receipt.source.digest, receipt.destination.digest);
    assert_eq!(receipt.source.asset, asset);
    assert_eq!(receipt.destination.asset, asset);

    let catalog = spool.catalog().unwrap();
    let entry = catalog.at_generation(&asset).unwrap();
    // No new generation, preferred placement untouched, original still valid.
    assert_eq!(entry.asset.generation, 1);
    assert_eq!(entry.preferred().location.volume, original);
    let volumes: Vec<_> = entry
        .placements()
        .map(|placement| placement.location.volume.clone())
        .collect();
    assert_eq!(volumes, [original.clone(), replica_volume.clone()]); // Read chain leads with the preferred placement and de-duplicates locations.
    let chain: Vec<_> = entry
        .read_chain()
        .iter()
        .map(|t| t.location.volume.clone())
        .collect();
    assert_eq!(chain, [original.clone(), replica_volume.clone()]);
    // Both volumes sealed and independently verifiable.
    assert!(spool.verify_volume(&original).unwrap().issues.is_empty());
    assert!(
        spool
            .verify_volume(&replica_volume)
            .unwrap()
            .issues
            .is_empty()
    );
    // Repeating the operation returns the same receipt and adds nothing.
    let again = spool
        .replicate(&op, &asset, &replica_volume, normal())
        .unwrap();
    assert_eq!(again, receipt);
    assert_eq!(
        spool
            .catalog()
            .unwrap()
            .at_generation(&asset)
            .unwrap()
            .placements()
            .count(),
        2
    );
    // Both the original preferred volume and the replica volume stay mounted; retiring
    // either would destroy a valid read position of the generation.
    let original_plan = spool.retire_plan(&original).unwrap();
    let replica_plan = spool.retire_plan(&replica_volume).unwrap();
    assert!(!original_plan.can_retire());
    assert!(!replica_plan.can_retire());
    assert_eq!(replica_plan.active_assets, vec![asset.clone()]);
    assert_eq!(replica_plan.active_bytes, b"same bytes".len() as u64);
    assert!(!spool.retire_volume(&replica_volume).unwrap().can_retire());
    assert!(!spool.media().retired(&replica_volume).unwrap());
    // Reusing the operation id for a different repair kind is rejected.
    assert!(matches!(
        spool.rearchive(&op, &asset, &id("other"), normal()),
        Err(Error::Conflict(_))
    ));
    // Replica state survives a process reopen through the R catalog rows.
    drop(spool);
    let spool = root.reopen();
    let reopened = spool.catalog().unwrap();
    let entry = reopened.at_generation(&asset).unwrap();
    assert_eq!(entry.replicas.len(), 1);
    assert_eq!(entry.replicas[0].location.volume, replica_volume);
    assert_eq!(entry.preferred().location.volume, original);
    assert_eq!(spool.repair_receipt(&op).unwrap(), receipt);
}

#[test]
fn replica_is_not_readable_until_sealed_and_byte_verified() {
    let root = Root::new();
    let spool = root.init();
    let original = sealed(&spool, &[input("a", b"sealed bytes")]);
    let replica_volume = id("copy");
    spool.create_volume(&replica_volume, None).unwrap();
    let asset = Asset::new(id("a"), 1).unwrap();
    let op = id("replica");

    // Interrupt after the copy is appended, sealed and read back, but before catalog
    // publication. The media is sealed yet the catalog must not offer it for reads.
    assert!(matches!(
        spool.replicate(&op, &asset, &replica_volume, fault(Stop::RepairDestination)),
        Err(Error::Interrupted(Stop::RepairDestination))
    ));
    let catalog = spool.catalog().unwrap();
    let entry = catalog.at_generation(&asset).unwrap();
    assert_eq!(entry.placements().count(), 1);
    assert_eq!(entry.preferred().location.volume, original);
    assert_eq!(
        spool
            .inspect_volume(&replica_volume)
            .unwrap()
            .unpublished_records,
        1
    );
    assert_eq!(
        spool.retire_plan(&replica_volume).unwrap().repairs,
        [op.clone()]
    );

    // Resuming publishes the verified replica and makes it eligible.
    drop(spool);
    let spool = root.reopen();
    let receipt = spool
        .replicate(&op, &asset, &replica_volume, normal())
        .unwrap();
    assert_eq!(receipt.destination.location.volume, replica_volume);
    let catalog = spool.catalog().unwrap();
    let entry = catalog.at_generation(&asset).unwrap();
    assert_eq!(entry.placements().count(), 2);
    assert_eq!(
        spool
            .inspect_volume(&replica_volume)
            .unwrap()
            .unpublished_records,
        0
    );
}
#[test]
fn retrieval_falls_back_to_the_other_replica_and_records_the_served_position() {
    let root = Root::new();
    let spool = root.init();
    let original = sealed(&spool, &[input("a", b"fallback bytes")]);
    let replica_volume = id("copy");
    spool.create_volume(&replica_volume, None).unwrap();
    let asset = Asset::new(id("a"), 1).unwrap();
    spool
        .replicate(&id("replica"), &asset, &replica_volume, normal())
        .unwrap();
    spool
        .enqueue(&id("request"), &id("a"), &id("output"), None)
        .unwrap();

    // Corrupt the preferred volume's payload. The pinned ticket still names it, but
    // staging must fall back to the other sealed placement of the same generation.
    let record = &spool.media().records(&original).unwrap()[0];
    let mut file = OpenOptions::new()
        .write(true)
        .open(spool.media().media_path(&original))
        .unwrap();
    file.seek(SeekFrom::Start(record.location.end - 1)).unwrap();
    file.write_all(b"!").unwrap();
    file.sync_all().unwrap();

    let batch = spool.stage_pending(1, normal()).unwrap();
    assert_eq!(batch.results[0].state, State::Staged);
    assert_eq!(batch.trace.metrics().switches, 1);
    let mounted: Vec<_> = batch
        .trace
        .events()
        .iter()
        .filter_map(|event| match event {
            coldspool::volume::Event::Mounted { volume, .. } => Some(volume.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(mounted, [original.clone(), replica_volume.clone()]);

    // The queue ticket stays pinned to the preferred position; the receipt records
    // the volume and extent that actually supplied the bytes.
    let request = spool.request(&id("request")).unwrap();
    assert_eq!(request.ticket.location.volume, original);
    let delivered = spool.deliver(&id("request"), normal()).unwrap();
    assert_eq!(delivered.ticket, request.ticket);
    assert_eq!(delivered.served.location.volume, replica_volume);
    assert_eq!(delivered.served.digest, request.ticket.digest);
    assert_eq!(
        fs::read(spool.delivery_path(&id("output"))).unwrap(),
        b"fallback bytes"
    );
    assert_eq!(spool.audit_delivery(&id("request")).unwrap(), delivered);
}

#[test]
fn failed_primary_reads_do_not_publish_staging_when_every_replica_fails() {
    let root = Root::new();
    let spool = root.init();
    let original = sealed(&spool, &[input("a", b"no good copy")]);
    let replica_volume = id("copy");
    spool.create_volume(&replica_volume, None).unwrap();
    let asset = Asset::new(id("a"), 1).unwrap();
    spool
        .replicate(&id("replica"), &asset, &replica_volume, normal())
        .unwrap();
    spool
        .enqueue(&id("request"), &id("a"), &id("output"), None)
        .unwrap();

    for volume in [&original, &replica_volume] {
        let record = &spool.media().records(volume).unwrap()[0];
        let mut file = OpenOptions::new()
            .write(true)
            .open(spool.media().media_path(volume))
            .unwrap();
        file.seek(SeekFrom::Start(record.location.end - 1)).unwrap();
        file.write_all(b"!").unwrap();
        file.sync_all().unwrap();
    }

    let batch = spool.stage_pending(1, normal()).unwrap();
    assert!(matches!(batch.results[0].state, State::Failed(_)));
    // Both placements were attempted and nothing was staged.
    assert_eq!(batch.trace.metrics().switches, 1);
    assert!(!spool.path().join("staging").join("request.bin").exists());
    assert!(!spool.path().join("staging").join("request.v1").exists());
    assert!(
        spool
            .deliver(&id("request"), normal())
            .is_err_and(|error| matches!(error, Error::Conflict(_)))
    );

    // Repairing the replica restores service through the fallback chain.
    let record = &spool.media().records(&replica_volume).unwrap()[0];
    let mut file = OpenOptions::new()
        .write(true)
        .open(spool.media().media_path(&replica_volume))
        .unwrap();
    file.seek(SeekFrom::Start(record.location.end - 1)).unwrap();
    file.write_all(b"y").unwrap();
    file.sync_all().unwrap();
    spool.retry(&id("request")).unwrap();
    spool.stage_pending(1, normal()).unwrap();
    let delivered = spool.deliver(&id("request"), normal()).unwrap();
    assert_eq!(delivered.served.location.volume, replica_volume);
}

#[test]
fn replica_and_move_coexist_and_each_remains_a_valid_read_position() {
    let root = Root::new();
    let spool = root.init();
    let original = sealed(&spool, &[input("a", b"movable bytes")]);
    let replica_volume = id("replica");
    let move_volume = id("moved");
    spool.create_volume(&replica_volume, None).unwrap();
    spool.create_volume(&move_volume, None).unwrap();
    let asset = Asset::new(id("a"), 1).unwrap();
    spool
        .replicate(&id("rep"), &asset, &replica_volume, normal())
        .unwrap();
    let moved = spool
        .rearchive(&id("mv"), &asset, &move_volume, normal())
        .unwrap();
    assert_eq!(moved.kind, coldspool::repair::RepairKind::Move);

    let catalog = spool.catalog().unwrap();
    let entry = catalog.at_generation(&asset).unwrap();
    assert_eq!(entry.preferred().location.volume, move_volume);
    let chain: Vec<_> = entry
        .read_chain()
        .iter()
        .map(|ticket| ticket.location.volume.clone())
        .collect();
    assert_eq!(
        chain,
        [
            move_volume.clone(),
            original.clone(),
            replica_volume.clone()
        ]
    );

    // A request enqueued after the move pins the new preferred position but still
    // falls back across the original and replica positions.
    spool
        .enqueue(&id("request"), &id("a"), &id("output"), None)
        .unwrap();
    let record = &spool.media().records(&move_volume).unwrap()[0];
    let mut file = OpenOptions::new()
        .write(true)
        .open(spool.media().media_path(&move_volume))
        .unwrap();
    file.seek(SeekFrom::Start(record.location.end - 1)).unwrap();
    file.write_all(b"!").unwrap();
    file.sync_all().unwrap();
    spool.stage_pending(1, normal()).unwrap();
    let delivered = spool.deliver(&id("request"), normal()).unwrap();
    assert_eq!(delivered.ticket.location.volume, move_volume);
    assert_eq!(delivered.served.location.volume, original);
    assert_eq!(spool.audit_archive().unwrap().inconsistent(), 0);
}

#[test]
fn legacy_v1_receipts_remain_readable_and_default_served_to_the_pinned_ticket() {
    let root = Root::new();
    let spool = root.init();
    sealed(&spool, &[input("a", b"legacy receipt")]);
    spool
        .enqueue(&id("request"), &id("a"), &id("output"), None)
        .unwrap();
    spool.stage_pending(1, normal()).unwrap();
    let request = spool.request(&id("request")).unwrap();

    // Rewrite the V2 stage receipt into the historical single-ticket V1 shape.
    let stage_path = root.0.join("staging").join("request.v1");
    let ticket = &request.ticket;
    let v1_row = format!(
        "request\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        ticket.asset.key,
        ticket.asset.generation,
        ticket.location.volume,
        ticket.location.offset,
        ticket.location.end,
        ticket.length,
        ticket.digest,
    );
    let content = format!("COLD-SPOOL-STAGE-V1\n{v1_row}\n");
    let checksum = Digest::of(content.as_bytes()).to_string();
    fs::write(&stage_path, format!("{content}SHA256\t{checksum}\n")).unwrap();

    let delivered = spool.deliver(&id("request"), normal()).unwrap();
    // A legacy receipt has no served ticket, so it is interpreted as the pinned one.
    assert_eq!(delivered.served, delivered.ticket);
    assert_eq!(delivered.ticket, request.ticket);
    assert_eq!(spool.audit_delivery(&id("request")).unwrap(), delivered);

    // The same applies to a legacy V1 delivery receipt rewritten after publication.
    let receipt_path = root.0.join("receipts").join("request.delivery.v1");
    let content = format!(
        "COLD-SPOOL-DELIVERY-V1\nrequest\toutput\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
        ticket.asset.key,
        ticket.asset.generation,
        ticket.location.volume,
        ticket.location.offset,
        ticket.location.end,
        ticket.length,
        ticket.digest,
    );
    let checksum = Digest::of(content.as_bytes()).to_string();
    fs::write(&receipt_path, format!("{content}SHA256\t{checksum}\n")).unwrap();
    let legacy = spool.delivery_receipt(&id("request")).unwrap();
    assert_eq!(legacy.served, legacy.ticket);
    assert_eq!(spool.audit_delivery(&id("request")).unwrap(), legacy);
}

#[test]
fn competing_open_is_rejected_until_lock_holder_exits() {
    let root = Root::new();
    let spool = root.init();
    assert!(matches!(Spool::open(&root.0), Err(Error::Busy)));
    drop(spool);
    assert!(Spool::open(&root.0).is_ok());
}
