use crate::volume::{NewRecord, Record, RecordKind, ScanStats, VolumeInfo, VolumeState, WriteStats};
use crate::{Asset, Digest, Error, Fault, Id, Result, Spool, Stop, Tier, fs, wire};
use std::collections::BTreeSet;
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
    /// Committed frames read from volume media to answer this call. Zero when the derived index
    /// answered directly; a rescan only happens on a cold or stale auxiliary state.
    pub scans: ScanStats,
}

#[derive(Clone, Debug)]
pub struct SealReceipt {
    pub volume: Id,
    pub records: usize,
    pub newly_published: usize,
    pub writes: WriteStats,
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
        let preflight = self.media().preflight(volume, batch)?;
        let mut scans = preflight.scans();
        let committed: Vec<_> = preflight
            .committed_batch()
            .iter()
            .filter(|record| record.kind == RecordKind::Archive)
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
                scans,
            });
        }
        if self.writer()?.as_ref() != Some(volume) {
            return Err(Error::Conflict(format!(
                "{volume} is not the active archive writer"
            )));
        }
        let catalog = self.catalog()?;
        let highest = preflight.highest_generations().clone();
        if preflight.copy_records() != 0 {
            return Err(Error::Corrupt(format!(
                "writer {volume} holds a repair copy"
            )));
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
        let (records, writes, writes_scan) = self.media().append(volume, &pending, fault)?;
        // The commit is the authority; only confirmed frames are ever counted.
        scans.frames_read = scans.frames_read.saturating_add(writes_scan.frames_read);
        Ok(BatchReceipt {
            batch: batch.clone(),
            volume: volume.clone(),
            records,
            writes,
            already_committed: false,
            scans,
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
        self.archive_receipt_scanned(volume, batch)
            .map(|(records, _)| records)
    }

    /// Like [`archive_receipt`](Self::archive_receipt) but also reports committed frames read
    /// from media while answering, so callers can check that lookups did not rescan history.
    pub fn archive_receipt_scanned(
        &self,
        volume: &Id,
        batch: &Id,
    ) -> Result<(Vec<Record>, ScanStats)> {
        let preflight = self.media().preflight(volume, batch)?;
        let records: Vec<_> = preflight
            .committed_batch()
            .iter()
            .filter(|item| item.kind == RecordKind::Archive)
            .cloned()
            .collect();
        if records.is_empty() {
            return Err(Error::Missing(format!("archive batch {volume}/{batch}")));
        }
        Ok((records, preflight.scans()))
    }
}
