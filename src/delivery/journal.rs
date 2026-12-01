use crate::{
    Asset, Digest, Error, Id, Result, fs,
    volume::{Location, ReadTicket},
    wire,
};
use std::{
    collections::BTreeSet,
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub(crate) const JOURNAL_HEADER: &str = "COLD-SPOOL-DELIVERY-LOG-V2";
const MAX_STATE: u64 = 64 * 1024 * 1024;

/// Where a journal record originated: an imported v1 receipt or a fresh delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Legacy,
    Native,
}

impl Origin {
    fn tag(self) -> &'static str {
        match self {
            Self::Legacy => "L",
            Self::Native => "N",
        }
    }

    fn parse(tag: &str) -> Result<Self> {
        match tag {
            "L" => Ok(Self::Legacy),
            "N" => Ok(Self::Native),
            _ => Err(Error::Corrupt(format!("unknown delivery origin {tag:?}"))),
        }
    }
}

/// One durable delivery record, addressable by its dense one-based position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryRecord {
    pub position: u64,
    pub origin: Origin,
    pub request: Id,
    pub destination: Id,
    pub ticket: ReadTicket,
}

/// The confirmed tail of a journal plus the byte length up to which rows validated.
#[derive(Clone, Debug, Default)]
pub(crate) struct LoadedJournal {
    pub(crate) records: Vec<DeliveryRecord>,
    pub(crate) confirmed_len: u64,
}

/// Read the journal, validating every complete row and reporting the confirmed byte end.
///
/// Rows before any tail must all validate and be dense. A trailing partial or
/// checksum-failing row is reported as corrupt here; the import/delivery driver decides
/// whether the confirmed prefix may be reused and the tail truncated.
pub(crate) fn load(path: &Path) -> Result<LoadedJournal> {
    let bytes = match fs::read_limited(path, MAX_STATE) {
        Ok(bytes) => bytes,
        Err(error) if error.is_missing_file() => return Ok(LoadedJournal::default()),
        Err(error) => return Err(error),
    };
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Error::Corrupt(format!("{} is not valid UTF-8", path.display())))?;
    let mut lines = text.split('\n');
    match lines.next() {
        Some(JOURNAL_HEADER) => {}
        Some(_) => {
            return Err(Error::Corrupt(format!(
                "expected {JOURNAL_HEADER} in {}",
                path.display()
            )));
        }
        None => {
            return Err(Error::Corrupt(format!(
                "empty delivery journal {}",
                path.display()
            )));
        }
    }
    let mut records = Vec::new();
    let mut requests = BTreeSet::new();
    let mut destinations = BTreeSet::new();
    let mut confirmed_len = JOURNAL_HEADER.len() as u64 + 1;
    let mut expected_position = 1u64;
    for line in lines {
        let row_start = confirmed_len;
        if line.is_empty() {
            // The final split after a trailing newline yields one empty element.
            if row_start == bytes.len() as u64 {
                break;
            }
            return Err(Error::Corrupt(format!(
                "empty delivery journal row in {}",
                path.display()
            )));
        }
        confirmed_len = row_start + line.len() as u64 + 1;
        let record = decode_row(line)
            .map_err(|error| Error::Corrupt(format!("{}: {error}", path.display())))?;
        if record.position != expected_position {
            return Err(Error::Corrupt(format!(
                "delivery journal positions must be dense; expected {expected_position}, found {} in {}",
                record.position,
                path.display()
            )));
        }
        if !requests.insert(record.request.clone()) {
            return Err(Error::Corrupt(format!(
                "duplicate delivery request {} in {}",
                record.request,
                path.display()
            )));
        }
        if !destinations.insert(record.destination.clone()) {
            return Err(Error::Corrupt(format!(
                "duplicate delivery destination {} in {}",
                record.destination,
                path.display()
            )));
        }
        expected_position = expected_position
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("delivery journal positions exhausted".into()))?;
        records.push(record);
    }
    Ok(LoadedJournal {
        records,
        confirmed_len,
    })
}

/// Append one record at the next dense position and durably sync the journal.
pub(crate) fn append(path: &Path, record: &DeliveryRecord) -> Result<()> {
    let line = encode_row(record);
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| Error::io("open delivery journal", path, error))?;
    if file
        .metadata()
        .map_err(|error| Error::io("inspect delivery journal", path, error))?
        .len()
        == 0
    {
        file.write_all(JOURNAL_HEADER.as_bytes())
            .map_err(|error| Error::io("write delivery journal header", path, error))?;
        file.write_all(b"\n")
            .map_err(|error| Error::io("write delivery journal header", path, error))?;
    }
    file.write_all(line.as_bytes())
        .map_err(|error| Error::io("write delivery journal", path, error))?;
    file.write_all(b"\n")
        .map_err(|error| Error::io("write delivery journal", path, error))?;
    fs::sync_file(&file, path)?;
    fs::sync_parent(path)?;
    Ok(())
}

/// Return the byte length of the longest validated prefix, tolerating a torn final row.
///
/// Used to recover from an interrupted append. Every row before the last must validate;
/// only the final row may fail, and it is the portion discarded by `truncate_tail`.
pub(crate) fn load_prefix_len(path: &Path) -> Result<u64> {
    let bytes = fs::read_limited(path, MAX_STATE)?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Error::Corrupt(format!("{} is not valid UTF-8", path.display())))?;
    let mut lines = text.split('\n');
    match lines.next() {
        Some(JOURNAL_HEADER) => {}
        _ => {
            return Err(Error::Corrupt(format!(
                "expected {JOURNAL_HEADER} in {}",
                path.display()
            )));
        }
    }
    let mut confirmed_len = JOURNAL_HEADER.len() as u64 + 1;
    let mut expected_position = 1u64;
    let rows: Vec<&str> = lines.collect();
    let last_index = rows.len().saturating_sub(1);
    for (index, line) in rows.iter().enumerate() {
        let row_start = confirmed_len;
        if line.is_empty() {
            if row_start == bytes.len() as u64 {
                return Ok(confirmed_len);
            }
            return Err(Error::Corrupt(format!(
                "empty delivery journal row in {}",
                path.display()
            )));
        }
        confirmed_len = row_start + line.len() as u64 + 1;
        match decode_row(line) {
            Ok(record) => {
                if record.position != expected_position {
                    return Err(Error::Corrupt(format!(
                        "delivery journal positions must be dense in {}",
                        path.display()
                    )));
                }
                expected_position += 1;
            }
            Err(error) => {
                if index == last_index {
                    return Ok(row_start);
                }
                return Err(Error::Corrupt(format!("{}: {error}", path.display())));
            }
        }
    }
    Ok(confirmed_len)
}

/// Drop bytes past the confirmed prefix after an interrupted append.
pub(crate) fn truncate_tail(path: &Path, confirmed_len: u64) -> Result<()> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| Error::io("open delivery journal for repair", path, error))?;
    let length = file
        .metadata()
        .map_err(|error| Error::io("inspect delivery journal", path, error))?
        .len();
    if length < confirmed_len {
        return Err(Error::Corrupt(
            "delivery journal shrank below its confirmed boundary".into(),
        ));
    }
    if length == confirmed_len {
        return Ok(());
    }
    file.set_len(confirmed_len)
        .map_err(|error| Error::io("truncate delivery journal", path, error))?;
    file.seek(SeekFrom::Start(confirmed_len))
        .map_err(|error| Error::io("seek delivery journal", path, error))?;
    let mut tail = Vec::new();
    file.read_to_end(&mut tail)
        .map_err(|error| Error::io("reread delivery journal", path, error))?;
    if !tail.is_empty() {
        return Err(Error::Corrupt(
            "delivery journal tail survived truncation".into(),
        ));
    }
    fs::sync_file(&file, path)?;
    fs::sync_parent(path)?;
    Ok(())
}

pub(crate) fn record_at(records: &[DeliveryRecord], position: u64) -> Result<&DeliveryRecord> {
    records
        .iter()
        .find(|record| record.position == position)
        .ok_or_else(|| Error::Missing(format!("delivery record at position {position}")))
}

pub(crate) fn find_request<'a>(
    records: &'a [DeliveryRecord],
    request: &Id,
) -> Option<&'a DeliveryRecord> {
    records.iter().find(|record| record.request == *request)
}

pub(crate) fn next_position(records: &[DeliveryRecord]) -> Result<u64> {
    match records.last() {
        None => Ok(1),
        Some(record) => record
            .position
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("delivery journal positions exhausted".into())),
    }
}
pub(crate) fn build_record(
    position: u64,
    origin: Origin,
    delivered: &crate::staging::Delivered,
) -> DeliveryRecord {
    DeliveryRecord {
        position,
        origin,
        request: delivered.request.clone(),
        destination: delivered.destination.clone(),
        ticket: delivered.ticket.clone(),
    }
}

fn encode_row(record: &DeliveryRecord) -> String {
    let ticket = &record.ticket;
    let location = &ticket.location;
    let body = format!(
        "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        record.position,
        record.origin.tag(),
        record.request,
        record.destination,
        ticket.asset.key,
        ticket.asset.generation,
        location.volume,
        location.offset,
        location.end,
        ticket.length,
        ticket.digest,
    );
    let digest = Digest::of(body.as_bytes());
    format!("{body}\t{digest}")
}

fn decode_row(line: &str) -> Result<DeliveryRecord> {
    let (body, checksum) = line
        .rsplit_once('\t')
        .ok_or_else(|| Error::Corrupt("delivery row missing checksum".into()))?;
    let digest: Digest = wire::parsed(checksum, "delivery row checksum")?;
    if Digest::of(body.as_bytes()) != digest {
        return Err(Error::Corrupt("delivery row checksum mismatch".into()));
    }
    let [
        position,
        origin,
        request,
        destination,
        key,
        generation,
        volume,
        offset,
        end,
        length,
        row_digest,
    ] = wire::fields(body)?;
    let asset = Asset::new(
        wire::parsed(key, "delivery key")?,
        wire::number(generation, "delivery generation")?,
    )
    .map_err(|error| Error::Corrupt(error.to_string()))?;
    let location = Location::new(
        wire::parsed(volume, "delivery volume")?,
        wire::number(offset, "delivery offset")?,
        wire::number(end, "delivery end")?,
    )?;
    let length = wire::number(length, "delivery payload length")?;
    if length >= location.span() || length > crate::volume::MAX_PAYLOAD {
        return Err(Error::Corrupt(
            "delivery payload length is outside extent".into(),
        ));
    }
    Ok(DeliveryRecord {
        position: wire::number(position, "delivery position")?,
        origin: Origin::parse(origin)?,
        request: wire::parsed(request, "delivery request")?,
        destination: wire::parsed(destination, "delivery destination")?,
        ticket: ReadTicket {
            asset,
            location,
            length,
            digest: wire::parsed(row_digest, "delivery digest")?,
        },
    })
}

pub(crate) fn journal_path(root: &Path) -> PathBuf {
    root.join("deliveries").join("journal.v2")
}

pub(crate) fn legacy_stem(name: &str) -> Option<&str> {
    name.strip_suffix(".delivery.v1")
}
