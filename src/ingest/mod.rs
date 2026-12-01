mod spans;

use crate::volume::{
    Layout, Location, NewRecord, Record, RecordKind, VolumeInfo, VolumeState, WriteStats,
};
use crate::{Asset, Digest, Error, Fault, Id, Result, Spool, Stop, Tier, fs, wire};
use spans::{Plan, PlanObject, Receipt};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

const WRITER_HEADER: &str = "COLD-SPOOL-WRITER-V1";

#[derive(Clone, Debug)]
pub struct Input {
    pub key: Id,
    pub tier: Tier,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct BatchReceipt {
    pub batch: Id,
    pub volume: Id,
    pub records: Vec<Record>,
    pub writes: WriteStats,
    pub already_committed: bool,
}

#[derive(Clone, Debug)]
pub struct SealReceipt {
    pub volume: Id,
    pub records: usize,
    pub newly_published: usize,
    pub writes: WriteStats,
}

/// One object of a batch that spans a volume sequence. The placement is the
/// actual committed position, never a planned one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchObject {
    pub key: Id,
    pub generation: u64,
    pub tier: Tier,
    pub volume: Id,
    pub location: Location,
    pub length: u64,
    pub digest: Digest,
}

#[derive(Clone, Debug)]
pub struct SpannedBatchReceipt {
    pub batch: Id,
    /// The pre-declared volume order, as recorded when the batch was planned.
    pub sequence: Vec<Id>,
    pub objects: Vec<BatchObject>,
    pub writes: WriteStats,
    pub already_committed: bool,
}

impl SpannedBatchReceipt {
    /// Volumes that actually received an object, in sequence order.
    pub fn used_volumes(&self) -> Vec<&Id> {
        let mut used: Vec<&Id> = Vec::new();
        for object in &self.objects {
            if used.last() != Some(&&object.volume) {
                used.push(&object.volume);
            }
        }
        used
    }
}

impl Input {
    pub fn from_file(key: Id, tier: Tier, path: &Path) -> Result<Self> {
        let bytes = fs::read_limited(path, crate::volume::MAX_PAYLOAD)?;
        Ok(Self { key, tier, bytes })
    }
}

impl Spool {
    pub fn create_volume(&self, id: &Id, capacity: Option<u64>) -> Result<VolumeInfo> {
        self.media()
            .create(id, capacity.unwrap_or(self.config().default_capacity))
    }

    pub fn writer(&self) -> Result<Option<Id>> {
        match wire::one_row(&self.state("ingest/writer.v1"), WRITER_HEADER) {
            Ok(row) => wire::parsed(&row, "writer volume").map(Some),
            Err(error) if error.is_missing_file() => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn use_volume(&self, volume: &Id) -> Result<()> {
        let writer = self.writer()?;
        if writer.as_ref() == Some(volume) {
            return Ok(());
        }
        if let Some(owner) = self.repair_reservation(volume)? {
            return Err(Error::Conflict(format!(
                "volume {volume} is reserved by repair {owner}"
            )));
        }
        if let Some(previous) = writer {
            if self.media().info(&previous)?.state() != VolumeState::Sealed {
                return Err(Error::Conflict(format!(
                    "writer volume {previous} must be sealed before changing volumes"
                )));
            }
            let catalog = self.catalog()?;
            if self
                .media()
                .records(&previous)?
                .iter()
                .any(|record| !catalog.contains_record(record))
            {
                return Err(Error::Conflict(format!(
                    "sealed writer {previous} has unpublished catalog records"
                )));
            }
        }
        let info = self.media().info(volume)?;
        if info.state() != VolumeState::Open
            || info.watermark.records != 0
            || info.extra_bytes() != 0
        {
            return Err(Error::Conflict(format!(
                "new writer {volume} must be an empty open volume"
            )));
        }
        wire::store(
            &self.state("ingest/writer.v1"),
            WRITER_HEADER,
            &format!("{volume}\n"),
        )
    }

    pub fn archive_batch(
        &self,
        volume: &Id,
        batch: &Id,
        input: &[Input],
        fault: Fault,
    ) -> Result<BatchReceipt> {
        let archived_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Invalid("system clock is before the Unix epoch".into()))?
            .as_secs();
        self.archive_batch_at(volume, batch, input, archived_at, fault)
    }

    pub fn archive_batch_at(
        &self,
        volume: &Id,
        batch: &Id,
        input: &[Input],
        archived_at: u64,
        fault: Fault,
    ) -> Result<BatchReceipt> {
        let prepared = self.prepare_batch(input)?;
        let prior = self.media().records(volume)?;
        let committed: Vec<_> = prior
            .iter()
            .filter(|record| record.kind == RecordKind::Archive && record.operation == *batch)
            .cloned()
            .collect();
        if !committed.is_empty() {
            if committed.len() != input.len()
                || committed
                    .iter()
                    .zip(&prepared)
                    .any(|(record, (input, hash))| {
                        record.asset.key != input.key
                            || record.tier != input.tier
                            || record.length != input.bytes.len() as u64
                            || record.digest != *hash
                    })
            {
                return Err(Error::Conflict(format!(
                    "archive batch {volume}/{batch} already committed with different inputs"
                )));
            }
            return Ok(BatchReceipt {
                batch: batch.clone(),
                volume: volume.clone(),
                records: committed,
                writes: WriteStats::default(),
                already_committed: true,
            });
        }
        if self.writer()?.as_ref() != Some(volume) {
            return Err(Error::Conflict(format!(
                "{volume} is not the active archive writer"
            )));
        }
        let catalog = self.catalog()?;
        let mut highest = BTreeMap::new();
        for record in &prior {
            if record.kind != RecordKind::Archive {
                return Err(Error::Corrupt(format!(
                    "writer {volume} holds a repair copy"
                )));
            }
            let version = highest.entry(&record.asset.key).or_insert(0u64);
            *version = (*version).max(record.asset.generation);
        }
        let pending = prepared
            .into_iter()
            .map(|(item, digest)| {
                let previous = catalog
                    .last_generation(&item.key)
                    .max(*highest.get(&item.key).unwrap_or(&0));
                let generation = previous.checked_add(1).ok_or_else(|| {
                    Error::Conflict(format!("generation space exhausted for {}", item.key))
                })?;
                Ok(NewRecord {
                    kind: RecordKind::Archive,
                    asset: Asset::new(item.key.clone(), generation)?,
                    tier: item.tier,
                    operation: batch.clone(),
                    bytes: &item.bytes,
                    digest,
                    archived_at,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let (records, writes) = self.media().append(volume, &pending, fault)?;
        Ok(BatchReceipt {
            batch: batch.clone(),
            volume: volume.clone(),
            records,
            writes,
            already_committed: false,
        })
    }

    fn prepare_batch<'a>(&self, input: &'a [Input]) -> Result<Vec<(&'a Input, Digest)>> {
        if input.is_empty() || input.len() > 4096 {
            return Err(Error::Invalid(
                "archive batches require 1..=4096 objects".into(),
            ));
        }
        let mut keys = BTreeSet::new();
        let mut total = 0u64;
        for item in input {
            if !keys.insert(&item.key) {
                return Err(Error::Invalid(format!(
                    "archive batch has repeated object key {}",
                    item.key
                )));
            }
            let length = item.bytes.len() as u64;
            if length > crate::volume::MAX_PAYLOAD {
                return Err(Error::Invalid(format!(
                    "object {} exceeds payload limit",
                    item.key
                )));
            }
            total += length;
            if total > self.config().max_batch_bytes {
                return Err(Error::Invalid(format!(
                    "archive batch exceeds {} bytes",
                    self.config().max_batch_bytes
                )));
            }
        }
        Ok(input
            .iter()
            .map(|item| (item, Digest::of(&item.bytes)))
            .collect())
    }

    pub fn seal_archive(&self, volume: &Id, fault: Fault) -> Result<SealReceipt> {
        if self.writer()?.as_ref() != Some(volume) {
            let old_records = self.media().records(volume)?;
            let catalog = self.catalog()?;
            if self.media().info(volume)?.state() != VolumeState::Sealed
                || old_records
                    .iter()
                    .any(|record| !catalog.contains_record(record))
            {
                return Err(Error::Conflict(format!(
                    "{volume} is not the active archive writer"
                )));
            }
            return Ok(SealReceipt {
                volume: volume.clone(),
                records: old_records.len(),
                newly_published: 0,
                writes: WriteStats::default(),
            });
        }
        let (records, writes) = self.media().seal(volume, fault)?;
        let mut catalog = self.catalog()?;
        let newly_published = catalog.insert_sealed(&records)?;
        if newly_published != 0 {
            self.store_catalog(&catalog)?;
        }
        fault.check(Stop::CatalogPublish)?;
        Ok(SealReceipt {
            volume: volume.clone(),
            records: records.len(),
            newly_published,
            writes,
        })
    }

    pub fn roll_volume(
        &self,
        previous: &Id,
        next: &Id,
        capacity: Option<u64>,
        fault: Fault,
    ) -> Result<SealReceipt> {
        if previous == next {
            return Err(Error::Invalid(
                "rollover requires two different volume ids".into(),
            ));
        }
        let seal = self.seal_archive(previous, fault)?;
        self.create_volume(next, capacity)?;
        self.use_volume(next)?;
        Ok(seal)
    }

    pub fn archive_receipt(&self, volume: &Id, batch: &Id) -> Result<Vec<Record>> {
        let records: Vec<_> = self
            .media()
            .records(volume)?
            .into_iter()
            .filter(|item| item.kind == RecordKind::Archive && item.operation == *batch)
            .collect();
        if records.is_empty() {
            return Err(Error::Missing(format!("archive batch {volume}/{batch}")));
        }
        Ok(records)
    }

    // --- Batches that span a pre-declared volume sequence -------------------

    /// A durable receipt for a spanned batch, if one has been finalized.
    pub fn spanned_receipt(&self, batch: &Id) -> Result<Option<SpannedBatchReceipt>> {
        let path = spans::receipt_path(self.path(), batch);
        let Some(receipt) = spans::load_receipt(&path)? else {
            return Ok(None);
        };
        if receipt.batch != *batch {
            return Err(Error::Corrupt(format!(
                "span receipt identity differs for {batch}"
            )));
        }
        for volume in receipt
            .objects
            .iter()
            .map(|item| &item.location.volume)
            .collect::<BTreeSet<_>>()
        {
            if self.media().info(volume)?.state() != VolumeState::Sealed {
                return Err(Error::Corrupt(format!(
                    "spanned batch {batch} receipt names unsealed volume {volume}"
                )));
            }
        }
        Ok(Some(SpannedBatchReceipt {
            batch: receipt.batch.clone(),
            sequence: receipt.sequence.clone(),
            objects: receipt
                .objects
                .iter()
                .map(|item| BatchObject {
                    key: item.key.clone(),
                    generation: item.generation,
                    tier: item.tier,
                    volume: item.location.volume.clone(),
                    location: item.location.clone(),
                    length: item.length,
                    digest: item.digest,
                })
                .collect(),
            writes: WriteStats::default(),
            already_committed: true,
        }))
    }

    pub fn spanned_archive_batch(
        &self,
        volumes: &[Id],
        batch: &Id,
        input: &[Input],
        fault: Fault,
    ) -> Result<SpannedBatchReceipt> {
        let archived_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Invalid("system clock is before the Unix epoch".into()))?
            .as_secs();
        self.spanned_archive_batch_at(volumes, batch, input, archived_at, fault)
    }

    /// Archive `input` in order across `volumes` in order, filling each volume
    /// until the next object plus its seal reserve no longer fits. Each object
    /// lands whole on a single volume. A volume that has received objects is
    /// sealed before the writer advances; volumes past the last-used one stay
    /// untouched. Repeating the same batch resumes from the first object that is
    /// not yet committed, so a confirmed prefix keeps its positions.
    pub fn spanned_archive_batch_at(
        &self,
        volumes: &[Id],
        batch: &Id,
        input: &[Input],
        archived_at: u64,
        fault: Fault,
    ) -> Result<SpannedBatchReceipt> {
        if let Some(done) = self.spanned_receipt(batch)? {
            self.check_receipt_input(&done, volumes, input)?;
            return Ok(done);
        }
        self.check_volume_sequence(volumes)?;
        let plan = self.spanned_plan(volumes, batch, input, archived_at)?;

        // Objects already committed keep their positions; resume after them.
        let mut committed = self.spanned_committed(&plan)?;
        let start = committed.len();
        if start == plan.objects.len() {
            let objects = self.spanned_objects(&plan, &committed)?;
            self.seal_spanned(&objects, fault)?;
            return self.finalize_spanned(&plan, &objects, WriteStats::default());
        }

        let prepared = self.prepare_batch(input)?;
        let widths = prepared
            .iter()
            .map(|(item, _)| Layout::record_bytes(&item.key, batch, item.bytes.len() as u64))
            .collect::<Result<Vec<_>>>()?;
        let placement = self.plan_placement(&plan, &widths, start, &committed)?;
        let mut stats = WriteStats::default();
        // The last object of the committed prefix, if any, tells us which volume
        // the writer is currently parked on.
        let mut previous = committed
            .last()
            .map(|record| record.location.volume.clone());
        for index in start..plan.objects.len() {
            let volume = &placement[index - start];
            // When the batch moves to a later volume, the previous one must be
            // sealed and its catalog published before the writer can advance.
            if previous.as_ref().is_some_and(|prev| prev != volume) {
                let prev = previous.clone().expect("checked previous volume");
                self.seal_archive(&prev, fault)?;
            }
            if self.media().info(volume)?.state() != VolumeState::Sealed {
                self.ensure_writer(volume)?;
            }
            let (item, digest) = prepared[index];
            let generation = self.next_generation(&plan, &committed)?;
            let new = NewRecord {
                kind: RecordKind::Archive,
                asset: Asset::new(item.key.clone(), generation)?,
                tier: item.tier,
                operation: batch.clone(),
                bytes: &item.bytes,
                digest,
                archived_at: plan.archived_at,
            };
            let (records, writes) = self.media().append(volume, &[new], fault)?;
            stats.media_syncs += writes.media_syncs;
            stats.metadata_updates += writes.metadata_updates;
            stats.bytes_written += writes.bytes_written;
            committed.push(records.into_iter().next().expect("one appended record"));
            previous = Some(volume.clone());
        }
        let objects = self.spanned_objects(&plan, &committed)?;
        self.seal_spanned(&objects, fault)?;
        self.finalize_spanned(&plan, &objects, stats)
    }

    /// Assign each remaining planned object (from `start`) to a volume in
    /// sequence order. A volume is filled until the next object plus its seal
    /// reserve would overflow, at which point the next volume continues. The
    /// committed prefix already occupies its positions, so packing resumes on
    /// the volume holding the last committed record.
    fn plan_placement(
        &self,
        plan: &Plan,
        widths: &[u64],
        start: usize,
        committed: &[Record],
    ) -> Result<Vec<Id>> {
        let mut slot = match committed.last() {
            Some(record) => plan
                .volumes
                .iter()
                .position(|volume| *volume == record.location.volume)
                .expect("committed record sits in a plan volume"),
            None => 0,
        };
        let mut placement = Vec::with_capacity(widths.len() - start);
        let mut count = 0u64;
        let mut data_end = 0u64;
        let mut capacity = 0u64;
        let mut seeded = false;
        for width in &widths[start..] {
            loop {
                if slot >= plan.volumes.len() {
                    let index = start + placement.len();
                    return Err(Error::Capacity {
                        volume: plan.volumes.last().expect("checked nonempty").to_string(),
                        needed: widths[index..].iter().sum(),
                        available: 0,
                    });
                }
                let volume = &plan.volumes[slot];
                if !seeded {
                    let info = self.media().info(volume)?;
                    if info.state() == VolumeState::Sealed
                        || info.extra_bytes() != 0
                        || (info.watermark.records != 0 && self.writer()?.as_ref() != Some(volume))
                    {
                        slot += 1;
                        continue;
                    }
                    count = info.watermark.records;
                    data_end = info.watermark.data_end;
                    capacity = info.capacity;
                    seeded = true;
                }
                let seal = Layout::seal_bytes(count + 1)?;
                if data_end + width + seal <= capacity {
                    placement.push(volume.clone());
                    data_end += width;
                    count += 1;
                    break;
                }
                slot += 1;
                seeded = false;
            }
        }
        Ok(placement)
    }

    /// Re-read every object named by a spanned batch receipt from its actual
    /// volume, extent and digest. Returns the number of objects checked.
    pub fn verify_spanned_receipt(&self, batch: &Id) -> Result<usize> {
        let receipt = self
            .spanned_receipt(batch)?
            .ok_or_else(|| Error::Missing(format!("spanned batch receipt {batch}")))?;
        let mut drive = crate::volume::Drive::new(self.config().drive.clone());
        let mut checked = 0usize;
        for object in &receipt.objects {
            let ticket = crate::volume::ReadTicket {
                asset: Asset {
                    key: object.key.clone(),
                    generation: object.generation,
                },
                location: object.location.clone(),
                length: object.length,
                digest: object.digest,
            };
            drive.mount(&self.media(), &object.volume)?;
            drive.read(&ticket)?;
            checked += 1;
        }
        drive.unmount();
        Ok(checked)
    }

    fn check_receipt_input(
        &self,
        done: &SpannedBatchReceipt,
        volumes: &[Id],
        input: &[Input],
    ) -> Result<()> {
        let mismatch = done.sequence.as_slice() != volumes
            || done.objects.len() != input.len()
            || done.objects.iter().zip(input).any(|(object, item)| {
                object.key != item.key
                    || object.tier != item.tier
                    || object.length != item.bytes.len() as u64
                    || object.digest != Digest::of(&item.bytes)
            });
        if mismatch {
            return Err(Error::Conflict(format!(
                "spanned batch {} already completed with different inputs",
                done.batch
            )));
        }
        Ok(())
    }

    fn check_volume_sequence(&self, volumes: &[Id]) -> Result<()> {
        if volumes.is_empty() || volumes.len() > 4096 {
            return Err(Error::Invalid(
                "a spanned batch needs 1..=4096 distinct volumes".into(),
            ));
        }
        let mut seen = BTreeSet::new();
        for volume in volumes {
            if !seen.insert(volume) {
                return Err(Error::Invalid(format!(
                    "volume {volume} appears twice in the sequence"
                )));
            }
            let info = self.media().info(volume)?;
            if info.state() != VolumeState::Sealed && info.extra_bytes() != 0 {
                return Err(Error::Conflict(format!(
                    "volume {volume} has an uncommitted tail; run `repair trim {volume}` before spanning to it"
                )));
            }
            if info.state() == VolumeState::Open
                && info.watermark.records != 0
                && self.writer()?.as_ref() != Some(volume)
            {
                return Err(Error::Conflict(format!(
                    "open volume {volume} with records is not the active writer"
                )));
            }
        }
        Ok(())
    }

    fn spanned_plan(
        &self,
        volumes: &[Id],
        batch: &Id,
        input: &[Input],
        archived_at: u64,
    ) -> Result<Plan> {
        let prepared = self.prepare_batch(input)?;
        let path = spans::plan_path(self.path(), batch);
        let planned = Plan {
            batch: batch.clone(),
            archived_at,
            volumes: volumes.to_vec(),
            objects: prepared
                .iter()
                .map(|(item, digest)| PlanObject {
                    key: item.key.clone(),
                    tier: item.tier,
                    length: item.bytes.len() as u64,
                    digest: *digest,
                })
                .collect(),
        };
        match spans::load_plan(&path)? {
            Some(existing) if existing == planned => Ok(existing),
            Some(_) => Err(Error::Conflict(format!(
                "spanned batch {batch} is already planned with different inputs"
            ))),
            None => {
                self.spanned_replay_guard(batch, &planned)?;
                spans::save_plan(&path, &planned)?;
                Ok(planned)
            }
        }
    }

    /// If committed records for this batch exist but no plan does, the intent was
    /// lost; refuse to silently re-adopt a partially written batch.
    fn spanned_replay_guard(&self, batch: &Id, plan: &Plan) -> Result<()> {
        for volume in &plan.volumes {
            if self
                .media()
                .records(volume)?
                .iter()
                .any(|record| record.kind == RecordKind::Archive && record.operation == *batch)
            {
                return Err(Error::Conflict(format!(
                    "spanned batch {batch} has committed records but no matching plan"
                )));
            }
        }
        Ok(())
    }

    fn spanned_committed(&self, plan: &Plan) -> Result<Vec<Record>> {
        let mut found: Vec<Record> = Vec::new();
        for volume in &plan.volumes {
            for record in self.media().records(volume)? {
                if record.kind == RecordKind::Archive && record.operation == plan.batch {
                    found.push(record);
                }
            }
        }
        // Order by position in the declared sequence, then by media offset,
        // never by volume name.
        let rank = |volume: &Id| {
            plan.volumes
                .iter()
                .position(|candidate| candidate == volume)
                .expect("record sits in a plan volume")
        };
        found.sort_by(|left, right| {
            (rank(&left.location.volume), left.location.offset)
                .cmp(&(rank(&right.location.volume), right.location.offset))
        });
        if found.len() > plan.objects.len() {
            return Err(Error::Conflict(format!(
                "spanned batch {} has more committed objects than planned",
                plan.batch
            )));
        }
        for (index, record) in found.iter().enumerate() {
            let planned = &plan.objects[index];
            if record.asset.key != planned.key
                || record.tier != planned.tier
                || record.digest != planned.digest
                || record.length != planned.length
                || record.archived_at != plan.archived_at
            {
                return Err(Error::Conflict(format!(
                    "committed object {index} of batch {} differs from the plan",
                    plan.batch
                )));
            }
        }
        Ok(found)
    }

    fn spanned_objects(&self, plan: &Plan, committed: &[Record]) -> Result<Vec<BatchObject>> {
        if committed.len() != plan.objects.len() {
            return Err(Error::Conflict(format!(
                "spanned batch {} is only partially committed",
                plan.batch
            )));
        }
        Ok(plan
            .objects
            .iter()
            .zip(committed)
            .map(|(planned, record)| BatchObject {
                key: planned.key.clone(),
                generation: record.asset.generation,
                tier: planned.tier,
                volume: record.location.volume.clone(),
                location: record.location.clone(),
                length: planned.length,
                digest: planned.digest,
            })
            .collect())
    }

    /// Seal and publish every volume that received an object of this batch. An
    /// already-sealed volume still needs its catalog records published, since a
    /// crash between the media seal and the catalog write leaves it sealed but
    /// unseen.
    fn seal_spanned(&self, objects: &[BatchObject], fault: Fault) -> Result<()> {
        let mut used = Vec::new();
        for object in objects {
            if used.last() != Some(&object.volume) {
                used.push(object.volume.clone());
            }
        }
        let catalog = self.catalog()?;
        for volume in used {
            let records = self.media().records(&volume)?;
            let published = records.iter().all(|record| catalog.contains_record(record));
            if self.media().info(&volume)?.state() == VolumeState::Sealed && published {
                continue;
            }
            if self.media().info(&volume)?.state() != VolumeState::Sealed
                && self.writer()?.as_ref() != Some(&volume)
            {
                self.use_volume(&volume)?;
            }
            self.seal_archive(&volume, fault)?;
        }
        Ok(())
    }

    fn finalize_spanned(
        &self,
        plan: &Plan,
        objects: &[BatchObject],
        writes: WriteStats,
    ) -> Result<SpannedBatchReceipt> {
        let mut receipt = Receipt {
            batch: plan.batch.clone(),
            archived_at: plan.archived_at,
            sequence: plan.volumes.clone(),
            objects: Vec::with_capacity(objects.len()),
        };
        for object in objects {
            receipt.objects.push(spans::ReceiptObject {
                key: object.key.clone(),
                generation: object.generation,
                tier: object.tier,
                location: object.location.clone(),
                length: object.length,
                digest: object.digest,
            });
        }
        spans::save_receipt(&spans::receipt_path(self.path(), &plan.batch), &receipt)?;
        fs::remove_if_exists(&spans::plan_path(self.path(), &plan.batch))?;
        Ok(SpannedBatchReceipt {
            batch: plan.batch.clone(),
            sequence: plan.volumes.clone(),
            objects: objects.to_vec(),
            writes,
            already_committed: false,
        })
    }

    fn ensure_writer(&self, volume: &Id) -> Result<()> {
        if self.writer()?.as_ref() == Some(volume) {
            return Ok(());
        }
        self.use_volume(volume)
    }

    fn next_generation(&self, plan: &Plan, committed: &[Record]) -> Result<u64> {
        let catalog = self.catalog()?;
        let planned = &plan.objects[committed.len()];
        let mut previous = catalog.last_generation(&planned.key);
        for volume in &plan.volumes {
            for record in self.media().records(volume)? {
                if record.kind == RecordKind::Archive && record.asset.key == planned.key {
                    previous = previous.max(record.asset.generation);
                }
            }
        }
        previous.checked_add(1).ok_or_else(|| {
            Error::Conflict(format!("generation space exhausted for {}", planned.key))
        })
    }
}
