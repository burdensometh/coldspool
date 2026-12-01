use crate::{Asset, Digest, Error, Id, Result, Tier, fs, wire::Reader};
use std::{fmt, fs::File, path::Path};

use super::{MAX_PAYLOAD, MAX_RECORDS, MAX_VOLUME, MIN_VOLUME};

const HEADER: &[u8; 8] = b"CSPVOL01";
const RECORD: &[u8; 4] = b"REC1";
const INDEX: &[u8; 8] = b"CSPIDX01";
const TRAILER: &[u8; 8] = b"CSPEND01";
const HEADER_BODY: usize = 8 + 1 + Id::MAX_LEN + 8;
const RECORD_FIXED: usize = 4 + 4 + 8 + 8 + 8 + 32;
const INDEX_ITEM: u64 = 8 + 8 + 32;
const INDEX_FIXED: u64 = 8 + 8 + 8 + 32;
const TRAILER_BYTES: u64 = 16;

pub struct Layout;

impl Layout {
    pub const HEADER_BYTES: u64 = (HEADER_BODY + 32) as u64;

    pub fn record_bytes(key: &Id, operation: &Id, payload: u64) -> Result<u64> {
        if payload > MAX_PAYLOAD {
            return Err(Error::Invalid(format!(
                "object payload exceeds {MAX_PAYLOAD} bytes"
            )));
        }
        Ok(RECORD_FIXED as u64
            + key.as_str().len() as u64
            + operation.as_str().len() as u64
            + payload)
    }

    pub fn seal_bytes(records: u64) -> Result<u64> {
        if records > MAX_RECORDS {
            return Err(Error::Conflict(format!(
                "volume exceeds {MAX_RECORDS} records"
            )));
        }
        Ok(INDEX_FIXED + INDEX_ITEM * records + TRAILER_BYTES)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Location {
    pub volume: Id,
    pub offset: u64,
    pub end: u64,
}

impl Location {
    pub fn new(volume: Id, offset: u64, end: u64) -> Result<Self> {
        if offset < Layout::HEADER_BYTES || end <= offset || end > MAX_VOLUME {
            return Err(Error::Corrupt(format!(
                "invalid extent {volume}:{offset}..{end}"
            )));
        }
        Ok(Self {
            volume,
            offset,
            end,
        })
    }

    pub fn span(&self) -> u64 {
        self.end - self.offset
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}..{}", self.volume, self.offset, self.end)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordKind {
    Archive,
    Copy,
}

impl RecordKind {
    fn from_byte(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Archive),
            1 => Ok(Self::Copy),
            _ => Err(Error::Corrupt(format!("unknown record kind {byte}"))),
        }
    }

    fn byte(self) -> u8 {
        match self {
            Self::Archive => 0,
            Self::Copy => 1,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Archive => "archive",
            Self::Copy => "copy",
        }
    }
}

impl fmt::Display for RecordKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub kind: RecordKind,
    pub asset: Asset,
    pub tier: Tier,
    pub operation: Id,
    pub digest: Digest,
    pub length: u64,
    pub archived_at: u64,
    pub location: Location,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watermark {
    pub records: u64,
    pub data_end: u64,
    pub sealed_end: Option<u64>,
}

impl Watermark {
    pub(crate) const EMPTY: Self = Self {
        records: 0,
        data_end: Layout::HEADER_BYTES,
        sealed_end: None,
    };

    pub fn committed_end(self) -> u64 {
        self.sealed_end.unwrap_or(self.data_end)
    }

    pub(crate) fn validate(self, capacity: u64) -> Result<()> {
        let seal =
            Layout::seal_bytes(self.records).map_err(|error| Error::Corrupt(error.to_string()))?;
        if self.data_end < Layout::HEADER_BYTES
            || self
                .data_end
                .checked_add(seal)
                .is_none_or(|end| end > capacity)
            || (self.records == 0) != (self.data_end == Layout::HEADER_BYTES)
            || self
                .sealed_end
                .is_some_and(|end| end != self.data_end + seal)
        {
            return Err(Error::Corrupt(
                "volume watermark is inconsistent with capacity".into(),
            ));
        }
        Ok(())
    }
}

pub(super) struct Header {
    pub(super) volume: Id,
    pub(super) capacity: u64,
}

impl Header {
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Layout::HEADER_BYTES as usize);
        bytes.extend_from_slice(HEADER);
        let id = self.volume.as_str().as_bytes();
        bytes.push(id.len() as u8);
        bytes.extend_from_slice(id);
        bytes.resize(8 + 1 + Id::MAX_LEN, 0);
        bytes.extend_from_slice(&self.capacity.to_le_bytes());
        bytes.extend_from_slice(&Digest::of(&bytes).0);
        bytes
    }

    pub(super) fn read(file: &mut File, path: &Path) -> Result<Self> {
        let mut bytes = [0; Layout::HEADER_BYTES as usize];
        fs::read_exact(file, path, &mut bytes)?;
        let (body, checksum) = bytes.split_at(HEADER_BODY);
        if Digest::of(body).0 != checksum {
            return Err(Error::Corrupt(format!(
                "volume header checksum in {}",
                path.display()
            )));
        }
        let mut reader = Reader::new(body);
        reader.expect(HEADER)?;
        let length = reader.byte()? as usize;
        let block = reader.take(Id::MAX_LEN)?;
        let (id, padding) = block
            .split_at_checked(length)
            .ok_or_else(|| Error::Corrupt("volume id too long".into()))?;
        if padding.iter().any(|byte| *byte != 0) {
            return Err(Error::Corrupt("nonzero volume header padding".into()));
        }
        let volume = decode_id(id)?;
        let capacity = reader.u64()?;
        reader.end()?;
        if !(MIN_VOLUME..=MAX_VOLUME).contains(&capacity) {
            return Err(Error::Corrupt("volume capacity outside v1 bounds".into()));
        }
        Ok(Self { volume, capacity })
    }
}

pub(super) fn encode_record(record: &Record) -> Vec<u8> {
    let key = record.asset.key.as_str().as_bytes();
    let operation = record.operation.as_str().as_bytes();
    let mut bytes = Vec::with_capacity(RECORD_FIXED + key.len() + operation.len());
    bytes.extend_from_slice(RECORD);
    bytes.extend_from_slice(&[
        record.kind.byte(),
        record.tier.byte(),
        key.len() as u8,
        operation.len() as u8,
    ]);
    bytes.extend_from_slice(&record.asset.generation.to_le_bytes());
    bytes.extend_from_slice(&record.length.to_le_bytes());
    bytes.extend_from_slice(&record.archived_at.to_le_bytes());
    bytes.extend_from_slice(&record.digest.0);
    bytes.extend_from_slice(key);
    bytes.extend_from_slice(operation);
    bytes
}

pub(super) fn read_record(
    file: &mut File,
    path: &Path,
    volume: &Id,
    offset: u64,
    bound: u64,
) -> Result<(Record, Digest)> {
    if bound.saturating_sub(offset) < RECORD_FIXED as u64 {
        return Err(Error::Corrupt(format!(
            "incomplete record header at {volume}:{offset}"
        )));
    }
    let mut fixed = [0u8; RECORD_FIXED];
    fs::read_exact(file, path, &mut fixed)?;
    let mut head = Reader::new(&fixed);
    head.expect(RECORD)?;
    let kind = RecordKind::from_byte(head.byte()?)?;
    let tier = Tier::from_byte(head.byte()?)?;
    let key_length = head.byte()? as usize;
    let operation_length = head.byte()? as usize;
    let generation = head.u64()?;
    let length = head.u64()?;
    let archived_at = head.u64()?;
    let digest = Digest(head.array()?);
    head.end()?;
    if generation == 0
        || length > MAX_PAYLOAD
        || key_length == 0
        || operation_length == 0
        || key_length > Id::MAX_LEN
        || operation_length > Id::MAX_LEN
    {
        return Err(Error::Corrupt(format!(
            "invalid v1 record widths at {volume}:{offset}"
        )));
    }
    let names_length = key_length + operation_length;
    let end = offset + RECORD_FIXED as u64 + names_length as u64 + length;
    if end > bound {
        return Err(Error::Corrupt(format!(
            "record crosses boundary at {volume}:{offset}"
        )));
    }
    let mut names = [0u8; Id::MAX_LEN * 2];
    let names = &mut names[..names_length];
    fs::read_exact(file, path, names)?;
    let key = decode_id(&names[..key_length])?;
    let operation = decode_id(&names[key_length..])?;
    let record = Record {
        kind,
        asset: Asset { key, generation },
        tier,
        operation,
        digest,
        length,
        archived_at,
        location: Location::new(volume.clone(), offset, end)?,
    };
    let checksum = Digest::of(&encode_record(&record));
    Ok((record, checksum))
}

fn decode_id(bytes: &[u8]) -> Result<Id> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::Corrupt("invalid media identifier encoding".into()))?;
    Id::new(text).map_err(|error| Error::Corrupt(error.to_string()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct IndexEntry {
    pub(super) offset: u64,
    pub(super) end: u64,
    pub(super) header_digest: Digest,
}

impl IndexEntry {
    pub(super) fn from_record(record: &Record, header_digest: Digest) -> Self {
        Self {
            offset: record.location.offset,
            end: record.location.end,
            header_digest,
        }
    }
}

pub(super) fn encode_index(items: &[IndexEntry], watermark: Watermark) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(INDEX);
    bytes.extend_from_slice(&watermark.records.to_le_bytes());
    bytes.extend_from_slice(&watermark.data_end.to_le_bytes());
    for item in items {
        bytes.extend_from_slice(&item.offset.to_le_bytes());
        bytes.extend_from_slice(&item.end.to_le_bytes());
        bytes.extend_from_slice(&item.header_digest.0);
    }
    bytes.extend_from_slice(&Digest::of(&bytes).0);
    let index_length = bytes.len() as u64;
    bytes.extend_from_slice(TRAILER);
    bytes.extend_from_slice(&index_length.to_le_bytes());
    bytes
}

pub(super) fn decode_index(bytes: &[u8], watermark: Watermark) -> Result<Vec<IndexEntry>> {
    let (index, tail) = bytes
        .split_at_checked(
            bytes
                .len()
                .checked_sub(TRAILER_BYTES as usize)
                .ok_or_else(|| Error::Corrupt("short index".into()))?,
        )
        .expect("checked index length");
    let mut tail = Reader::new(tail);
    tail.expect(TRAILER)?;
    if tail.u64()? != index.len() as u64 {
        return Err(Error::Corrupt(
            "seal trailer points outside the index".into(),
        ));
    }
    let (body, checksum) = index
        .split_at_checked(
            index
                .len()
                .checked_sub(32)
                .ok_or_else(|| Error::Corrupt("short index checksum".into()))?,
        )
        .expect("checked checksum length");
    if Digest::of(body).0 != checksum {
        return Err(Error::Corrupt("volume index checksum mismatch".into()));
    }
    let mut reader = Reader::new(body);
    reader.expect(INDEX)?;
    if reader.u64()? != watermark.records || reader.u64()? != watermark.data_end {
        return Err(Error::Corrupt(
            "index disagrees with committed watermark".into(),
        ));
    }
    let mut expected_offset = Layout::HEADER_BYTES;
    let mut result = Vec::with_capacity(watermark.records as usize);
    for _ in 0..watermark.records {
        let offset = reader.u64()?;
        let end = reader.u64()?;
        let header_digest = Digest(reader.array()?);
        if offset != expected_offset || end <= offset || end > watermark.data_end {
            return Err(Error::Corrupt(format!(
                "nonsequential index extent at {offset}..{end}"
            )));
        }
        result.push(IndexEntry {
            offset,
            end,
            header_digest,
        });
        expected_offset = end;
    }
    reader.end()?;
    if expected_offset != watermark.data_end {
        return Err(Error::Corrupt("index does not cover committed data".into()));
    }
    Ok(result)
}
