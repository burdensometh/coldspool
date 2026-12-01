use crate::{Asset, Digest, Error, Id, Result, Tier, fs, wire::Reader};
use std::{fmt, fs::File, path::Path};

use super::{MAX_PAYLOAD, MAX_RECORDS, MAX_VOLUME, MIN_VOLUME};

const HEADER: &[u8; 8] = b"CSPVOL01";
const RECORD: &[u8; 4] = b"REC1";
const INDEX: &[u8; 8] = b"CSPIDX01";
const SEGMENT_INDEX: &[u8; 8] = b"CSPIDX02";
const TRAILER: &[u8; 8] = b"CSPEND01";
const HEADER_BODY: usize = 8 + 1 + Id::MAX_LEN + 8;
const RECORD_FIXED: usize = 4 + 4 + 8 + 8 + 8 + 32;
const INDEX_ITEM: u64 = 8 + 8 + 32;
const INDEX_FIXED: u64 = 8 + 8 + 8 + 32;
const TRAILER_BYTES: u64 = 16;

/// Maximum frames grouped under one segment anchor in a v2 segment index.
pub(crate) const SEGMENT_FRAMES: u64 = 256;
/// Largest a frame span LEB128 can encode within the sealed capacity bounds.
const MAX_VARINT_LEN: usize = 5;
/// Smallest possible v2 footer: fixed header, zero segments, checksum, trailer.
const MIN_V2_FOOTER: u64 = 8 + 8 + 8 + 8 + 32 + TRAILER_BYTES;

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
        Ok(Self::v1_seal_bytes(records).max(Self::v2_seal_bytes(records)))
    }

    pub fn v1_seal_bytes(records: u64) -> u64 {
        INDEX_FIXED + INDEX_ITEM * records + TRAILER_BYTES
    }

    /// Upper bound on the v2 segment index byte size. Every frame contributes
    /// one width-capped LEB128 span and one 32-byte header digest; each segment
    /// adds an absolute anchor and its frame count.
    pub fn v2_seal_bytes(records: u64) -> u64 {
        let segments = records.div_ceil(SEGMENT_FRAMES);
        8 + 8 + 8 + 8
            + segments * (8 + 4)
            + records * (MAX_VARINT_LEN as u64 + 32)
            + 32
            + TRAILER_BYTES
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum IndexGeneration {
    V1,
    V2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watermark {
    pub records: u64,
    pub data_end: u64,
    pub sealed_end: Option<u64>,
    pub generation: IndexGeneration,
}

impl Watermark {
    pub(crate) const EMPTY: Self = Self {
        records: 0,
        data_end: Layout::HEADER_BYTES,
        sealed_end: None,
        generation: IndexGeneration::V2,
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
        {
            return Err(Error::Corrupt(
                "volume watermark is inconsistent with capacity".into(),
            ));
        }
        if let Some(end) = self.sealed_end {
            let footer = end.checked_sub(self.data_end).ok_or_else(|| {
                Error::Corrupt("sealed end precedes committed data".to_string())
            })?;
            match self.generation {
                IndexGeneration::V1 if footer != Layout::v1_seal_bytes(self.records) => {
                    return Err(Error::Corrupt(
                        "v1 watermark seal size disagrees with its index".into(),
                    ));
                }
                IndexGeneration::V2
                    if footer > Layout::v2_seal_bytes(self.records) || footer < MIN_V2_FOOTER =>
                {
                    return Err(Error::Corrupt(
                        "v2 watermark seal size is outside the segment index bounds".into(),
                    ));
                }
                _ => {}
            }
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
pub(crate) struct IndexEntry {
    pub(crate) offset: u64,
    pub(crate) end: u64,
    pub(crate) header_digest: Digest,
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

/// Checksum of the encoded frame header, matching what seal time recorded.
pub(crate) fn record_header_digest(record: &Record) -> Digest {
    Digest::of(&encode_record(record))
}

/// Public-by-crate fixture mirror of an index entry, used to rebuild native v1
/// media in integration tests without exposing the internal entry type.
#[derive(Clone, Debug)]
pub struct IndexEntryFixture {
    pub offset: u64,
    pub end: u64,
    pub header_digest: Digest,
}

/// Encode a legacy v1 index from fixture entries.
pub(crate) fn encode_index_fixture(
    items: &[IndexEntryFixture],
    watermark: Watermark,
) -> Vec<u8> {
    let entries: Vec<IndexEntry> = items
        .iter()
        .map(|item| IndexEntry {
            offset: item.offset,
            end: item.end,
            header_digest: item.header_digest.clone(),
        })
        .collect();
    encode_index(&entries, watermark)
}

/// Encode the original v1 absolute-coordinate index. Retained for reading
/// native v1 volumes and for tests that reproduce legacy sealed media.
#[allow(dead_code)]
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

pub(crate) fn index_generation_of(bytes: &[u8]) -> Option<IndexGeneration> {
    match bytes.first_chunk::<8>() {
        Some(INDEX) => Some(IndexGeneration::V1),
        Some(SEGMENT_INDEX) => Some(IndexGeneration::V2),
        _ => None,
    }
}

/// Encode the compact segment index. Frame spans are LEB128 deltas relative to
/// each segment anchor, so long sequential volumes no longer repeat two absolute
/// u64 coordinates per frame while every entry still resolves to its original
/// absolute position.
pub(super) fn encode_segment_index(
    items: &[IndexEntry],
    watermark: Watermark,
) -> Result<Vec<u8>> {
    if items.len() as u64 != watermark.records {
        return Err(Error::Corrupt(
            "segment index entry count disagrees with watermark".into(),
        ));
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(SEGMENT_INDEX);
    bytes.extend_from_slice(&watermark.records.to_le_bytes());
    bytes.extend_from_slice(&watermark.data_end.to_le_bytes());
    let segments = watermark.records.div_ceil(SEGMENT_FRAMES);
    bytes.extend_from_slice(&segments.to_le_bytes());

    let mut spans = Vec::new();
    let mut digest_block = Vec::with_capacity((watermark.records as usize) * 32);
    let mut cursor = Layout::HEADER_BYTES;
    for (slot, item) in items.iter().enumerate() {
        if slot % SEGMENT_FRAMES as usize == 0 {
            if item.offset != cursor {
                return Err(Error::Corrupt(
                    "segment anchor does not start on a frame boundary".into(),
                ));
            }
            let count = SEGMENT_FRAMES.min(watermark.records - slot as u64);
            bytes.extend_from_slice(&item.offset.to_le_bytes());
            bytes.extend_from_slice(&(count as u32).to_le_bytes());
        }
        if item.end <= item.offset {
            return Err(Error::Corrupt("nonpositive frame span in segment index".into()));
        }
        write_leb128(&mut spans, item.end - item.offset)?;
        digest_block.extend_from_slice(&item.header_digest.0);
        cursor = item.end;
    }
    if cursor != watermark.data_end {
        return Err(Error::Corrupt(
            "segment index does not cover committed data".into(),
        ));
    }
    bytes.extend_from_slice(&spans);
    bytes.extend_from_slice(&digest_block);
    bytes.extend_from_slice(&Digest::of(&bytes).0);
    let index_length = bytes.len() as u64;
    bytes.extend_from_slice(TRAILER);
    bytes.extend_from_slice(&index_length.to_le_bytes());
    Ok(bytes)
}

/// Decode a segment index back into the same absolute `IndexEntry` shape used by
/// the v1 reader, so mounted drives keep binary-searching original positions.
pub(super) fn decode_segment_index(
    bytes: &[u8],
    watermark: Watermark,
) -> Result<Vec<IndexEntry>> {
    let (index, tail) = bytes
        .split_at_checked(
            bytes
                .len()
                .checked_sub(TRAILER_BYTES as usize)
                .ok_or_else(|| Error::Corrupt("short segment index".into()))?,
        )
        .expect("checked segment index length");
    let mut tail = Reader::new(tail);
    tail.expect(TRAILER)?;
    if tail.u64()? != index.len() as u64 {
        return Err(Error::Corrupt(
            "seal trailer points outside the segment index".into(),
        ));
    }
    let (body, checksum) = index
        .split_at_checked(
            index
                .len()
                .checked_sub(32)
                .ok_or_else(|| Error::Corrupt("short segment index checksum".into()))?,
        )
        .expect("checked checksum length");
    if Digest::of(body).0 != checksum {
        return Err(Error::Corrupt(
            "segment index checksum mismatch".into(),
        ));
    }
    let mut reader = Reader::new(body);
    reader.expect(SEGMENT_INDEX)?;
    if reader.u64()? != watermark.records || reader.u64()? != watermark.data_end {
        return Err(Error::Corrupt(
            "segment index disagrees with committed watermark".into(),
        ));
    }
    let segments = reader.u64()?;
    if segments != watermark.records.div_ceil(SEGMENT_FRAMES) {
        return Err(Error::Corrupt(
            "segment index has an unexpected segment count".into(),
        ));
    }
    struct Anchor {
        offset: u64,
        count: u32,
    }
    let mut anchors = Vec::with_capacity(segments as usize);
    for _ in 0..segments {
        let offset = reader.u64()?;
        let count = reader.u32()?;
        if count == 0 || count as u64 > SEGMENT_FRAMES {
            return Err(Error::Corrupt("segment frame count out of bounds".into()));
        }
        anchors.push(Anchor { offset, count });
    }

    let header_end = 8 + 8 + 8 + 8 + segments as usize * (8 + 4);
    let digest_len = watermark.records as usize * 32;
    let digest_offset = body
        .len()
        .checked_sub(digest_len)
        .ok_or_else(|| Error::Corrupt("segment digest block has the wrong length".into()))?;
    if digest_offset < header_end {
        return Err(Error::Corrupt(
            "segment digest block overlaps its anchors".into(),
        ));
    }
    let span_bytes = &body[header_end..digest_offset];
    let digest_block = &body[digest_offset..];
    if digest_block.len() != digest_len {
        return Err(Error::Corrupt(
            "segment digest block has the wrong length".into(),
        ));
    }

    let mut result = Vec::with_capacity(watermark.records as usize);
    let mut span_reader = Reader::new(span_bytes);
    let mut expected = Layout::HEADER_BYTES;
    let mut slot = 0u64;
    for anchor in &anchors {
        if anchor.offset != expected {
            return Err(Error::Corrupt(
                "segment anchor is not adjacent to the previous frame".into(),
            ));
        }
        let mut offset = anchor.offset;
        for _ in 0..anchor.count {
            let span = read_leb128(&mut span_reader)?;
            let end = offset.checked_add(span).ok_or_else(|| {
                Error::Corrupt("segment frame span overflows the volume".to_string())
            })?;
            if end > watermark.data_end {
                return Err(Error::Corrupt(
                    "segment frame crosses committed data end".into(),
                ));
            }
            let digest = Digest(
                digest_block
                    .get(slot as usize * 32..slot as usize * 32 + 32)
                    .ok_or_else(|| Error::Corrupt("missing segment frame digest".into()))?
                    .try_into()
                    .expect("checked digest width"),
            );
            result.push(IndexEntry {
                offset,
                end,
                header_digest: digest,
            });
            offset = end;
            slot += 1;
        }
        expected = offset;
    }
    span_reader.end()?;
    if slot != watermark.records || expected != watermark.data_end {
        return Err(Error::Corrupt(
            "segment index does not cover committed data".into(),
        ));
    }
    Ok(result)
}

/// Encode a LEB128 unsigned integer.
fn write_leb128(out: &mut Vec<u8>, mut value: u64) -> Result<()> {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
    if out.len() > (MAX_RECORDS as usize) * MAX_VARINT_LEN {
        return Err(Error::Corrupt("frame span exceeds LEB128 width bound".into()));
    }
    Ok(())
}

fn read_leb128(reader: &mut Reader<'_>) -> Result<u64> {
    let mut value = 0u64;
    for shift in 0..MAX_VARINT_LEN {
        let byte = reader.byte()?;
        value |= u64::from(byte & 0x7f) << (shift * 7);
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(Error::Corrupt(
        "frame span LEB128 is wider than its bound".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watermark(records: u64, data_end: u64) -> Watermark {
        Watermark {
            records,
            data_end,
            sealed_end: Some(data_end + 1),
            generation: IndexGeneration::V2,
        }
    }

    fn entries_for(records: u64) -> Vec<IndexEntry> {
        let mut result = Vec::new();
        let mut offset = Layout::HEADER_BYTES;
        for slot in 0..records {
            // Alternate small and large spans to exercise multi-byte LEB128.
            let span = if slot % 2 == 0 { 90u64 } else { 200_000u64 };
            result.push(IndexEntry {
                offset,
                end: offset + span,
                header_digest: Digest([(slot % 256) as u8; 32]),
            });
            offset += span;
        }
        result
    }

    #[test]
    fn segment_codec_round_trips_absolute_positions_across_segments() {
        for records in [0u64, 1, 255, 256, 257, 513, 1024] {
            let items = entries_for(records);
            let mark = watermark(records, items.last().map_or(Layout::HEADER_BYTES, |e| e.end));
            let encoded = encode_segment_index(&items, mark).unwrap();
            let decoded = decode_segment_index(&encoded, mark).unwrap();
            assert_eq!(decoded, items, "round trip mismatch at {records} records");
            assert_eq!(index_generation_of(&encoded), Some(IndexGeneration::V2));
        }
    }

    #[test]
    fn segment_index_is_compact_relative_to_v1() {
        let records = 1_000u64;
        let items = entries_for(records);
        let mark = watermark(records, items.last().unwrap().end);
        let v2 = encode_segment_index(&items, mark).unwrap().len() as u64;
        let v1 = Layout::v1_seal_bytes(records);
        assert!(v2 < v1, "v2 {v2} should be smaller than v1 {v1}");
        assert!(v2 <= Layout::v2_seal_bytes(records));
    }

    #[test]
    fn leb128_handles_boundary_widths() {
        for value in [0u64, 1, 127, 128, 16_383, 16_384, 2_097_152, u32::MAX as u64] {
            let mut bytes = Vec::new();
            write_leb128(&mut bytes, value).unwrap();
            assert_eq!(read_leb128(&mut Reader::new(&bytes)).unwrap(), value);
        }
    }

    #[test]
    fn corrupted_segment_index_is_rejected() {
        let items = entries_for(300);
        let mark = watermark(300, items.last().unwrap().end);
        let mut encoded = encode_segment_index(&items, mark).unwrap();
        let flip = encoded.len() / 2;
        encoded[flip] ^= 0x01;
        assert!(decode_segment_index(&encoded, mark).is_err());
    }
}
