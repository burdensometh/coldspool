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

// A sealed volume of six equal payloads. Requests that skip one record between
// members force a non-zero seek, since adjacent records read for free.
fn wheel(spool: &Spool) -> (Id, Vec<coldspool::volume::Record>) {
    let volume = writer(spool, "wheel", None);
    let payloads: Vec<Input> = (0..6)
        .map(|n| input(&format!("r{n}"), format!("p{n}{n}").as_bytes()))
        .collect();
    append(spool, &volume, "batch", &payloads);
    spool.seal_archive(&volume, normal()).unwrap();
    let records = spool.media().records(&volume).unwrap();
    (volume, records)
}

#[test]
fn budgeted_round_takes_until_exact_fit_then_defers_the_rest_untouched() {
    let root = Root::new();
    let spool = root.init();
    let (volume, records) = wheel(&spool);
    // r0 -> r2 -> r4 each skip a record, so every read past the first seeks.
    spool
        .enqueue(&id("a"), &id("r0"), &id("out-a"), None)
        .unwrap();
    spool
        .enqueue(&id("b"), &id("r2"), &id("out-b"), None)
        .unwrap();
    spool
        .enqueue(&id("c"), &id("r4"), &id("out-c"), None)
        .unwrap();
    let a = records[0].location.offset;

    // A fresh mount resets the head to zero, so "a" alone costs its full
    // offset. A budget equal to that admits "a" exactly (spent == budget) and
    // the first member that would exceed it, plus the rest, defer.
    let batch = spool.stage_round(a, normal()).unwrap();
    let round = batch.round.clone().expect("a round was scoped");
    assert_eq!(round.volume, volume);
    assert_eq!(
        round
            .members
            .iter()
            .map(|member| member.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert_eq!(batch.results.len(), 1);
    assert_eq!(batch.results[0].request, id("a"));
    assert_eq!(batch.results[0].state, State::Staged);
    assert_eq!(batch.deferred, [id("b"), id("c")]);
    assert_eq!(batch.spent, a);
    assert_eq!(batch.remaining, 0);
    assert_eq!(batch.trace.seek_bytes_on(&volume), batch.spent);

    // Deferred members stay pending and never count an attempt.
    assert_eq!(spool.request(&id("b")).unwrap().state, State::Pending);
    assert_eq!(spool.request(&id("b")).unwrap().attempts, 0);
    assert_eq!(spool.request(&id("c")).unwrap().attempts, 0);
    assert_eq!(spool.request(&id("a")).unwrap().attempts, 1);

    // A resumed execution re-mounts, so "b" costs its own offset from zero; "c"
    // then needs a real seek across r3 and defers under the same budget.
    let b = records[2].location.offset;
    let second = spool.stage_round(b, normal()).unwrap();
    assert_eq!(second.results.len(), 1);
    assert_eq!(second.results[0].request, id("b"));
    assert_eq!(second.spent, b);
    assert_eq!(second.deferred, [id("c")]);
    assert_eq!(spool.request(&id("c")).unwrap().attempts, 0);
}

#[test]
fn resumed_round_keeps_its_membership_and_excludes_later_arrivals() {
    let root = Root::new();
    let spool = root.init();
    let (_volume, records) = wheel(&spool);
    spool
        .enqueue(&id("a"), &id("r0"), &id("out-a"), None)
        .unwrap();
    spool
        .enqueue(&id("b"), &id("r2"), &id("out-b"), None)
        .unwrap();
    spool
        .enqueue(&id("c"), &id("r4"), &id("out-c"), None)
        .unwrap();
    let (a, b, c) = (
        records[0].location.offset,
        records[2].location.offset,
        records[4].location.offset,
    );

    // First execution scopes round 1 and, on budget a, stages only "a".
    let first = spool.stage_round(a, normal()).unwrap();
    let round_one = first.round.clone().unwrap();
    assert_eq!(first.deferred, [id("b"), id("c")]);

    // A later request on the same volume is a new arrival, not a member.
    spool
        .enqueue(&id("d"), &id("r5"), &id("out-d"), Some(Tier::Rush))
        .unwrap();

    // Reopening with its own budget resumes round 1 and never admits "d".
    let second = spool.stage_round(b, normal()).unwrap();
    assert_eq!(second.round.as_ref().unwrap().sequence, round_one.sequence);
    assert_eq!(second.round.as_ref().unwrap().members, round_one.members);
    assert_eq!(second.results.len(), 1);
    assert_eq!(second.results[0].request, id("b"));
    assert_eq!(second.spent, b);
    assert_eq!(second.deferred, [id("c")]);
    assert_eq!(spool.request(&id("d")).unwrap().state, State::Pending);

    // Round 1 exhausts with "c"; the next execution opens a fresh round for "d".
    let third = spool.stage_round(c, normal()).unwrap();
    assert_eq!(third.results[0].request, id("c"));
    assert!(third.deferred.is_empty());
    let fourth = spool
        .stage_round(records[5].location.offset, normal())
        .unwrap();
    let round_two = fourth.round.clone().unwrap();
    assert_eq!(round_two.sequence, round_one.sequence + 1);
    assert_eq!(round_two.members, [id("d")]);
    assert_eq!(fourth.results[0].request, id("d"));
}

#[test]
fn plan_matches_the_execution_budget_and_changes_no_state() {
    let root = Root::new();
    let spool = root.init();
    let (_volume, records) = wheel(&spool);
    spool
        .enqueue(&id("a"), &id("r0"), &id("out-a"), None)
        .unwrap();
    spool
        .enqueue(&id("b"), &id("r2"), &id("out-b"), None)
        .unwrap();
    let a = records[0].location.offset;

    // A plan that models exact-fit admission reports the same split as a run,
    // and leaves the queue and round file untouched.
    let plan = spool.plan_round(a).unwrap();
    let round = plan.round.clone().unwrap();
    assert!(!plan.resuming);
    assert_eq!(round.members, [id("a"), id("b")]);
    assert!(plan.items[0].taken);
    assert!(!plan.items[1].taken);
    assert_eq!(plan.spent, a);
    assert_eq!(plan.remaining, 0);
    assert!(
        spool
            .requests()
            .unwrap()
            .iter()
            .all(|item| item.state == State::Pending && item.attempts == 0)
    );

    let batch = spool.stage_round(a, normal()).unwrap();
    assert_eq!(batch.round.as_ref().unwrap().members, round.members);
    assert_eq!(batch.deferred, [id("b")]);
    assert_eq!(batch.spent, plan.spent);
    assert_eq!(batch.remaining, plan.remaining);
}

#[test]
fn the_first_overrun_defers_every_later_member_even_a_zero_cost_one() {
    let root = Root::new();
    let spool = root.init();
    let (_volume, records) = wheel(&spool);
    // Stage "c" durably but crash before the queue transition, mimicking an
    // interrupted run. It stays pending yet already holds its staged bytes, so
    // its next read would cost nothing.
    spool
        .enqueue(&id("c"), &id("r5"), &id("out-c"), None)
        .unwrap();
    assert!(matches!(
        spool.stage_pending(1, fault(Stop::StageReceipt)),
        Err(Error::Interrupted(Stop::StageReceipt))
    ));
    assert_eq!(spool.request(&id("c")).unwrap().state, State::Pending);
    spool
        .enqueue(&id("a"), &id("r0"), &id("out-a"), None)
        .unwrap();
    spool
        .enqueue(&id("b"), &id("r3"), &id("out-b"), None)
        .unwrap();
    let a = records[0].location.offset;

    // Scope order is by media offset: a, b, c. With a budget of a, "b" is the
    // first member to overrun, so "c" defers too despite costing zero now.
    let batch = spool.stage_round(a, normal()).unwrap();
    let round = batch.round.clone().unwrap();
    assert_eq!(
        round.members.iter().map(|m| m.as_str()).collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert_eq!(batch.results.len(), 1);
    assert_eq!(batch.results[0].request, id("a"));
    assert_eq!(batch.deferred, [id("b"), id("c")]);
    assert_eq!(batch.spent, a);
    // "c" was never attempted even though its bytes were already staged.
    assert_eq!(spool.request(&id("c")).unwrap().attempts, 0);
}

#[test]
fn zero_budget_is_rejected_before_any_round_is_scoped() {
    let root = Root::new();
    let spool = root.init();
    let (_volume, _records) = wheel(&spool);
    spool
        .enqueue(&id("a"), &id("r0"), &id("out-a"), None)
        .unwrap();
    assert!(matches!(
        spool.stage_round(0, normal()),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(spool.plan_round(0), Err(Error::Invalid(_))));
    // No round file was written, so a later valid budget still numbers round 1.
    let batch = spool.stage_round(1, normal()).unwrap();
    assert_eq!(batch.round.unwrap().sequence, 1);
}

#[test]
fn plan_and_run_agree_when_a_staged_member_precedes_a_pending_one() {
    let root = Root::new();
    let spool = root.init();
    let (_volume, records) = wheel(&spool);
    // Stage "b" (r2) durably, then interrupt before the queue transition so it
    // is pinned but still pending and already holds its bytes.
    spool
        .enqueue(&id("b"), &id("r2"), &id("out-b"), None)
        .unwrap();
    assert!(matches!(
        spool.stage_pending(1, fault(Stop::StageReceipt)),
        Err(Error::Interrupted(Stop::StageReceipt))
    ));
    spool
        .enqueue(&id("a"), &id("r0"), &id("out-a"), None)
        .unwrap();
    spool
        .enqueue(&id("c"), &id("r4"), &id("out-c"), None)
        .unwrap();
    let r0 = records[0].location.offset;
    let r2 = records[2].location.offset;
    let r4 = records[4].location.offset;

    // Scope order is by offset: a (r0), b (r2), c (r4). "b" is staged and
    // costs nothing, so with budget r0 both "a" and the free "b" are admitted;
    // "c" then needs a real seek across r3 and is the first to overrun.
    let plan = spool.plan_round(r0).unwrap();
    assert_eq!(
        plan.round
            .as_ref()
            .unwrap()
            .members
            .iter()
            .map(|m| m.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert!(plan.items[0].taken);
    assert_eq!(plan.items[0].cost, r0);
    assert_eq!(plan.items[1].cost, 0);
    assert!(plan.items[1].staged);
    assert!(plan.items[1].taken);
    assert!(!plan.items[2].taken);
    let batch = spool.stage_round(r0, normal()).unwrap();
    assert_eq!(batch.spent, plan.spent);
    assert_eq!(batch.remaining, plan.remaining);
    assert_eq!(
        batch.deferred,
        plan.items
            .iter()
            .filter(|item| !item.taken)
            .map(|item| item.request.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(batch.deferred, [id("c")]);
    // Confirm the offsets we asserted are distinct and ordered as expected.
    assert!(r0 < r2 && r2 < r4);
}

#[test]
fn an_interrupted_budgeted_run_resumes_the_same_round_after_reopen() {
    let root = Root::new();
    let spool = root.init();
    let (_volume, records) = wheel(&spool);
    spool
        .enqueue(&id("a"), &id("r0"), &id("out-a"), None)
        .unwrap();
    spool
        .enqueue(&id("b"), &id("r2"), &id("out-b"), None)
        .unwrap();
    let r0 = records[0].location.offset;

    // Stop after the first member's durable receipt, before its queue update.
    assert!(matches!(
        spool.stage_round(r0, fault(Stop::StageReceipt)),
        Err(Error::Interrupted(Stop::StageReceipt))
    ));
    drop(spool);

    let spool = root.reopen();
    // The round survived the exit and is still round 1 with both members.
    let plan = spool.plan_round(r0).unwrap();
    assert!(plan.resuming);
    assert_eq!(plan.round.as_ref().unwrap().sequence, 1);
    assert_eq!(plan.round.as_ref().unwrap().members, [id("a"), id("b")]);

    // The first member is now free (already staged); the second needs its seek.
    let r2 = records[2].location.offset;
    let batch = spool.stage_round(r2, normal()).unwrap();
    assert_eq!(batch.round.as_ref().unwrap().sequence, 1);
    assert_eq!(
        batch
            .results
            .iter()
            .map(|w| w.request.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    // Selected movement is the single real seek to "b"; "a" rode free.
    assert_eq!(batch.spent, r2);
    assert_eq!(batch.remaining, 0);
    assert!(batch.deferred.is_empty());
}
