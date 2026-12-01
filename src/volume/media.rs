use super::{
    Layout, Location, MAX_VOLUME, MIN_VOLUME, Record, RecordKind, Watermark,
    format::{Header, IndexEntry, decode_index, encode_index, encode_record, read_record},
    seek,
};
use crate::{Asset, Digest, Error, Fault, Id, Result, Stop, Tier, fs, wire};
use std::{fs::File, io::Read, path::PathBuf};

const MARK_HEADER: &str = "COLD-SPOOL-WATERMARK-V1";
const RETIRED_HEADER: &str = "COLD-SPOOL-RETIRED-V1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeState {
    Open,
    Sealed,
}

impl std::fmt::Display for VolumeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Open => "open",
            Self::Sealed => "sealed",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VolumeInfo {
    pub id: Id,
    pub capacity: u64,
    pub physical_end: u64,
    pub watermark: Watermark,
}

impl VolumeInfo {
    pub fn state(&self) -> VolumeState {
        if self.watermark.sealed_end.is_some() {
            VolumeState::Sealed
        } else {
            VolumeState::Open
        }
    }

    pub fn extra_bytes(&self) -> u64 {
        self.physical_end
            .saturating_sub(self.watermark.committed_end())
    }

    pub fn available(&self) -> Result<u64> {
        if self.state() == VolumeState::Sealed || self.extra_bytes() != 0 {
            return Ok(0);
        }
        Ok(self.capacity - self.watermark.data_end - Layout::seal_bytes(self.watermark.records)?)
    }
}

pub(crate) struct NewRecord<'a> {
    pub(crate) kind: RecordKind,
    pub(crate) asset: Asset,
    pub(crate) tier: Tier,
    pub(crate) operation: Id,
    pub(crate) bytes: &'a [u8],
    pub(crate) digest: Digest,
    pub(crate) archived_at: u64,
}

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct WriteStats {
    pub media_syncs: u64,
    pub metadata_updates: u64,
    pub bytes_written: u64,
}

#[derive(Clone, Debug)]
pub struct Media {
    path: PathBuf,
}

pub(super) struct OpenVolume {
    pub(super) file: File,
    pub(super) path: PathBuf,
    pub(super) info: VolumeInfo,
}

impl Media {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn media_path(&self, volume: &Id) -> PathBuf {
        self.path.join(format!("{volume}.csp"))
    }

    pub fn watermark_path(&self, volume: &Id) -> PathBuf {
        self.path.join(format!("{volume}.watermark"))
    }

    pub fn volume_ids(&self) -> Result<Vec<Id>> {
        let entries = std::fs::read_dir(&self.path)
            .map_err(|error| Error::io("list volumes", &self.path, error))?;
        let mut ids = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| Error::io("read volume entry", &self.path, error))?;
            if let Some(id) = entry
                .file_name()
                .to_str()
                .and_then(|text| text.strip_suffix(".csp"))
            {
                ids.push(wire::parsed(id, "volume file name")?);
            }
        }
        ids.sort();
        Ok(ids)
    }

    pub(crate) fn create(&self, id: &Id, capacity: u64) -> Result<VolumeInfo> {
        if !(MIN_VOLUME..=MAX_VOLUME).contains(&capacity) {
            return Err(Error::Invalid(format!(
                "volume capacity must be {MIN_VOLUME}..={MAX_VOLUME}"
            )));
        }
        let path = self.media_path(id);
        let mark = self.watermark_path(id);
        if fs::exists(&mark)? {
            let info = self.info(id)?;
            if info.capacity != capacity {
                return Err(Error::Conflict(format!(
                    "volume {id} exists with capacity {}",
                    info.capacity
                )));
            }
            return Ok(info);
        }
        let header = Header {
            volume: id.clone(),
            capacity,
        }
        .encode();
        if fs::exists(&path)? {
            let file = fs::open(&path)?;
            if fs::metadata_len(&file, &path)? != Layout::HEADER_BYTES
                || !fs::matches(&path, Digest::of(&header), Layout::HEADER_BYTES)?
            {
                return Err(Error::Conflict(format!(
                    "volume {id} has media without its original watermark"
                )));
            }
        } else {
            fs::write_durable(&path, &header)?;
        }
        self.store_mark(id, Watermark::EMPTY)?;
        self.info(id)
    }

    pub fn info(&self, id: &Id) -> Result<VolumeInfo> {
        Ok(self.open_validated(id, false)?.info)
    }

    pub fn retired(&self, id: &Id) -> Result<bool> {
        let path = self.path.join(format!("{id}.retired"));
        match wire::one_row(&path, RETIRED_HEADER) {
            Ok(row) if row == id.as_str() => Ok(true),
            Ok(_) => Err(Error::Corrupt(format!(
                "retirement identity does not match volume {id}"
            ))),
            Err(error) if error.is_missing_file() => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn mark_retired(&self, id: &Id) -> Result<()> {
        wire::store(
            &self.path.join(format!("{id}.retired")),
            RETIRED_HEADER,
            &format!("{id}\n"),
        )
    }

    pub(super) fn open_validated(&self, id: &Id, writable: bool) -> Result<OpenVolume> {
        let path = self.media_path(id);
        let mut file = if writable {
            fs::open_rw(&path)?
        } else {
            fs::open(&path)?
        };
        let header = Header::read(&mut file, &path)?;
        if header.volume != *id {
            return Err(Error::Corrupt(format!(
                "volume file {id} holds header for {}",
                header.volume
            )));
        }
        let watermark = self.load_mark(id)?;
        watermark.validate(header.capacity)?;
        let physical_end = fs::metadata_len(&file, &path)?;
        if physical_end < watermark.committed_end() || physical_end > header.capacity {
            return Err(Error::Corrupt(format!(
                "volume {id} length {physical_end} outside committed {} and capacity {}",
                watermark.committed_end(),
                header.capacity
            )));
        }
        if watermark.sealed_end.is_some_and(|end| end != physical_end) {
            return Err(Error::Corrupt(format!(
                "sealed volume {id} has an unexpected tail"
            )));
        }
        let info = VolumeInfo {
            id: id.clone(),
            capacity: header.capacity,
            physical_end,
            watermark,
        };
        Ok(OpenVolume { file, path, info })
    }

    pub fn records(&self, id: &Id) -> Result<Vec<Record>> {
        let mut opened = self.open_validated(id, false)?;
        let indexed = opened
            .info
            .watermark
            .sealed_end
            .map(|_| opened.index())
            .transpose()?;
        opened
            .scan(indexed.as_deref())
            .map(|scanned| scanned.into_iter().map(|(record, _)| record).collect())
    }

    pub(crate) fn append(
        &self,
        id: &Id,
        pending: &[NewRecord<'_>],
        fault: Fault,
    ) -> Result<(Vec<Record>, WriteStats)> {
        if pending.is_empty() {
            return Err(Error::Invalid(
                "an archive batch requires at least one object".into(),
            ));
        }
        let mut opened = self.open_validated(id, true)?;
        opened.require_writable()?;
        let mut offset = opened.info.watermark.data_end;
        let mut records = Vec::with_capacity(pending.len());
        for item in pending {
            let length = item.bytes.len() as u64;
            let extent = Layout::record_bytes(&item.asset.key, &item.operation, length)?;
            let end = offset + extent;
            if end > opened.info.capacity {
                return Err(Error::Capacity {
                    volume: id.to_string(),
                    needed: end - opened.info.watermark.data_end,
                    available: opened.info.available()?,
                });
            }
            records.push(Record {
                kind: item.kind,
                asset: item.asset.clone(),
                tier: item.tier,
                operation: item.operation.clone(),
                digest: item.digest,
                length,
                archived_at: item.archived_at,
                location: Location::new(id.clone(), offset, end)?,
            });
            offset = end;
        }
        let count = opened.info.watermark.records + records.len() as u64;
        let seal_bytes = Layout::seal_bytes(count)?;
        if offset + seal_bytes > opened.info.capacity {
            let previous = opened.info.watermark;
            return Err(Error::Capacity {
                volume: id.to_string(),
                needed: offset - previous.data_end + seal_bytes
                    - Layout::seal_bytes(previous.records)?,
                available: opened.info.available()?,
            });
        }

        let data_start = opened.info.watermark.data_end;
        seek(&mut opened.file, &opened.path, data_start)?;
        let mut stats = WriteStats::default();
        for (item, record) in pending.iter().zip(&records) {
            fs::write(&mut opened.file, &opened.path, &encode_record(record))?;
            fs::write(&mut opened.file, &opened.path, item.bytes)?;
            fs::sync_file(&opened.file, &opened.path)?;
            stats.media_syncs += 1;
        }
        stats.bytes_written = offset - data_start;
        fault.check(Stop::AppendBody)?;
        self.store_mark(
            id,
            Watermark {
                records: count,
                data_end: offset,
                sealed_end: None,
            },
        )?;
        stats.metadata_updates += 1;
        fault.check(Stop::AppendWatermark)?;
        Ok((records, stats))
    }

    pub(crate) fn seal(&self, id: &Id, fault: Fault) -> Result<(Vec<Record>, WriteStats)> {
        let mut opened = self.open_validated(id, true)?;
        if opened.info.state() == VolumeState::Sealed {
            return Ok((self.records(id)?, WriteStats::default()));
        }
        opened.require_writable()?;
        let scanned = opened.scan(None)?;
        let (records, entries): (Vec<Record>, Vec<IndexEntry>) = scanned.into_iter().unzip();
        let new_index = encode_index(&entries, opened.info.watermark);
        seek(
            &mut opened.file,
            &opened.path,
            opened.info.watermark.data_end,
        )?;
        fs::write(&mut opened.file, &opened.path, &new_index)?;
        fs::sync_file(&opened.file, &opened.path)?;
        fault.check(Stop::SealFooter)?;
        let mut watermark = opened.info.watermark;
        watermark.sealed_end = Some(watermark.data_end + new_index.len() as u64);
        self.store_mark(id, watermark)?;
        fault.check(Stop::SealWatermark)?;
        Ok((
            records,
            WriteStats {
                media_syncs: 1,
                metadata_updates: 1,
                bytes_written: new_index.len() as u64,
            },
        ))
    }

    /// Describe the bytes past the committed watermark without parsing them: the truncation
    /// point, the byte count and a digest over the exact bytes. Parsing is deliberately avoided
    /// so that damaged tails remain describable and removable.
    pub(crate) fn uncommitted_image(&self, id: &Id) -> Result<(u64, u64, Digest)> {
        let mut opened = self.open_validated(id, false)?;
        if opened.info.state() == VolumeState::Sealed {
            return Err(Error::Conflict(format!(
                "sealed volume {id} cannot be trimmed"
            )));
        }
        let offset = opened.info.watermark.data_end;
        let bytes = opened.info.physical_end - offset;
        if bytes == 0 {
            return Ok((offset, 0, Digest::of(&[])));
        }
        seek(&mut opened.file, &opened.path, offset)?;
        let (digest, count) = Digest::read((&mut opened.file).take(bytes))
            .map_err(|error| Error::io("hash uncommitted tail", &opened.path, error))?;
        if count != bytes {
            return Err(Error::Corrupt(format!(
                "uncommitted tail of {id} shortened while reading"
            )));
        }
        Ok((offset, bytes, digest))
    }

    /// Hash the exact bytes in `offset..offset + bytes`, requiring them to still exist.
    pub(crate) fn image_digest(&self, id: &Id, offset: u64, bytes: u64) -> Result<Digest> {
        let mut opened = self.open_validated(id, false)?;
        if opened.info.state() == VolumeState::Sealed {
            return Err(Error::Conflict(format!(
                "sealed volume {id} cannot be trimmed"
            )));
        }
        if opened.info.watermark.data_end != offset || opened.info.physical_end != offset + bytes {
            return Err(Error::Corrupt(format!(
                "volume {id} tail no longer spans {offset}..{}",
                offset + bytes
            )));
        }
        if bytes == 0 {
            return Ok(Digest::of(&[]));
        }
        seek(&mut opened.file, &opened.path, offset)?;
        let (digest, count) = Digest::read((&mut opened.file).take(bytes))
            .map_err(|error| Error::io("hash uncommitted tail", &opened.path, error))?;
        if count != bytes {
            return Err(Error::Corrupt(format!(
                "uncommitted tail of {id} shortened while reading"
            )));
        }
        Ok(digest)
    }

    /// Confirm that the uncommitted region still matches a previously captured image. Returns
    /// true when the bytes have already been removed, so a retried truncation can finish from
    /// its stored plan without re-reading them.
    pub(crate) fn confirm_uncommitted(
        &self,
        id: &Id,
        offset: u64,
        bytes: u64,
        removed: Digest,
    ) -> Result<bool> {
        let opened = self.open_validated(id, true)?;
        if opened.info.state() == VolumeState::Sealed {
            return Err(Error::Conflict(format!(
                "sealed volume {id} cannot be trimmed"
            )));
        }
        if opened.info.watermark.data_end != offset {
            return Err(Error::Corrupt(format!(
                "volume {id} watermark moved from {offset} to {}",
                opened.info.watermark.data_end
            )));
        }
        if opened.info.physical_end == offset {
            return Ok(true);
        }
        if opened.info.physical_end != offset + bytes {
            return Err(Error::Corrupt(format!(
                "volume {id} tail moved from {bytes} to {} bytes",
                opened.info.physical_end - offset
            )));
        }
        let digest = self.image_digest(id, offset, bytes)?;
        if digest != removed {
            return Err(Error::Corrupt(format!(
                "volume {id} uncommitted bytes changed since capture"
            )));
        }
        Ok(false)
    }

    /// Discard bytes past `offset`, which must equal the committed watermark. The committed
    /// region below the watermark is not touched.
    pub(crate) fn truncate_uncommitted(&self, id: &Id, offset: u64) -> Result<u64> {
        let opened = self.open_validated(id, true)?;
        if opened.info.state() == VolumeState::Sealed {
            return Err(Error::Conflict(format!(
                "sealed volume {id} cannot be trimmed"
            )));
        }
        if opened.info.watermark.data_end != offset {
            return Err(Error::Corrupt(format!(
                "volume {id} watermark moved from {offset} to {}",
                opened.info.watermark.data_end
            )));
        }
        let extra = opened.info.extra_bytes();
        if extra != 0 {
            opened
                .file
                .set_len(offset)
                .map_err(|error| Error::io("trim uncommitted tail", &opened.path, error))?;
            fs::sync_file(&opened.file, &opened.path)?;
        }
        Ok(extra)
    }

    pub(crate) fn inspect_tail(&self, id: &Id) -> Result<TailSummary> {
        let mut volume = self.open_validated(id, false)?;
        let start = volume.info.watermark.committed_end();
        let end = volume.info.physical_end;
        if start == end {
            return Ok(TailSummary::default());
        }
        let mut tail = TailSummary {
            bytes: end - start,
            ..TailSummary::default()
        };
        let mut offset = start;
        let mut stop = end;
        while offset < end {
            seek(&mut volume.file, &volume.path, offset)?;
            match read_record(&mut volume.file, &volume.path, id, offset, end) {
                Ok((record, _)) => {
                    let payload = volume.payload(&record)?;
                    if Digest::of(&payload) == record.digest {
                        tail.complete_frames += 1;
                        tail.frames.push(TailFrame::new(&record));
                        offset = record.location.end;
                    } else {
                        stop = offset;
                        break;
                    }
                }
                Err(Error::Corrupt(_)) => {
                    stop = offset;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        if offset < end {
            tail.first_unclassified_offset = Some(stop);
        }
        Ok(tail)
    }

    fn load_mark(&self, id: &Id) -> Result<Watermark> {
        let path = self.watermark_path(id);
        let row = wire::one_row(&path, MARK_HEADER)?;
        let [volume, count, data_end, sealed_end] = wire::fields(&row)?;
        if volume != id.as_str() {
            return Err(Error::Corrupt(format!(
                "incorrect watermark identity for {id}"
            )));
        }
        Ok(Watermark {
            records: wire::number(count, "record count")?,
            data_end: wire::number(data_end, "committed end")?,
            sealed_end: if sealed_end == "-" {
                None
            } else {
                Some(wire::number(sealed_end, "sealed end")?)
            },
        })
    }

    fn store_mark(&self, id: &Id, watermark: Watermark) -> Result<()> {
        let end = watermark
            .sealed_end
            .map_or_else(|| "-".to_owned(), |value| value.to_string());
        wire::store(
            &self.watermark_path(id),
            MARK_HEADER,
            &format!(
                "{id}\t{}\t{}\t{end}\n",
                watermark.records, watermark.data_end
            ),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TailFrame {
    pub asset: Asset,
    pub kind: RecordKind,
    pub location: Location,
    pub length: u64,
    pub digest: Digest,
}

impl TailFrame {
    fn new(record: &Record) -> Self {
        Self {
            asset: record.asset.clone(),
            kind: record.kind,
            location: record.location.clone(),
            length: record.length,
            digest: record.digest,
        }
    }
}

impl std::fmt::Display for TailFrame {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}\t{}\t{}\t{}\t{}",
            self.location, self.asset, self.kind, self.length, self.digest
        )
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TailSummary {
    pub bytes: u64,
    /// Frames past the watermark that are structurally complete and whose payload digest
    /// matches the digest recorded in the frame header. None of them are archived.
    pub complete_frames: u64,
    /// Every complete, digest-verified frame in physical order.
    pub frames: Vec<TailFrame>,
    /// Offset of the first byte that cannot be confirmed as a complete, digest-verified
    /// frame. Everything from here to the physical end is unclassified.
    pub first_unclassified_offset: Option<u64>,
}

impl OpenVolume {
    pub(super) fn index(&mut self) -> Result<Vec<IndexEntry>> {
        let watermark = self.info.watermark;
        let end = watermark
            .sealed_end
            .ok_or_else(|| Error::Conflict(format!("volume {} is not sealed", self.info.id)))?;
        seek(&mut self.file, &self.path, watermark.data_end)?;
        let mut bytes = vec![0u8; (end - watermark.data_end) as usize];
        fs::read_exact(&mut self.file, &self.path, &mut bytes)?;
        decode_index(&bytes, watermark)
    }

    fn require_writable(&self) -> Result<()> {
        if self.info.state() == VolumeState::Sealed {
            return Err(Error::Conflict(format!(
                "volume {} is already sealed",
                self.info.id
            )));
        }
        if self.info.extra_bytes() != 0 {
            return Err(Error::Conflict(format!(
                "volume {} has an uncommitted tail; inspect and trim before writing",
                self.info.id
            )));
        }
        Ok(())
    }

    fn scan(&mut self, index: Option<&[IndexEntry]>) -> Result<Vec<(Record, IndexEntry)>> {
        let watermark = self.info.watermark;
        let mut offset = Layout::HEADER_BYTES;
        let mut result = Vec::with_capacity(watermark.records as usize);
        for slot in 0..watermark.records as usize {
            seek(&mut self.file, &self.path, offset)?;
            let (record, checksum) = read_record(
                &mut self.file,
                &self.path,
                &self.info.id,
                offset,
                watermark.data_end,
            )?;
            let actual = IndexEntry::from_record(&record, checksum);
            if index.is_some_and(|items| items.get(slot) != Some(&actual)) {
                return Err(Error::Corrupt(format!(
                    "seal index disagrees at {}:{offset}",
                    self.info.id
                )));
            }
            offset = record.location.end;
            result.push((record, actual));
        }
        if offset != watermark.data_end {
            return Err(Error::Corrupt(format!(
                "committed records do not reach end of {}",
                self.info.id
            )));
        }
        Ok(result)
    }

    pub(super) fn payload(&mut self, record: &Record) -> Result<Vec<u8>> {
        let mut payload = Vec::with_capacity(record.length as usize);
        let mut reader = (&mut self.file).take(record.length);
        reader
            .read_to_end(&mut payload)
            .map_err(|error| Error::io("read payload", &self.path, error))?;
        if payload.len() as u64 != record.length {
            return Err(Error::Corrupt(format!(
                "truncated payload at {}",
                record.location
            )));
        }
        Ok(payload)
    }
}
