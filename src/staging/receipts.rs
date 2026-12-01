use crate::{Asset, Digest, Error, Id, Result, volume::ReadTicket, wire};
use std::path::Path;

const STAGE: &str = "COLD-SPOOL-STAGE-V1";
const BLOB: &str = "COLD-SPOOL-STAGE-BLOB-V1";
const DELIVERY: &str = "COLD-SPOOL-DELIVERY-V1";
const INTENT: &str = "COLD-SPOOL-DELIVERY-INTENT-V1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Staged {
    pub request: Id,
    pub ticket: ReadTicket,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivered {
    pub request: Id,
    pub destination: Id,
    pub ticket: ReadTicket,
}

/// One request's claim on a shared staged blob. Several holds may name the same
/// blob; the blob bytes exist while at least one hold does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Hold {
    pub(super) request: Id,
    pub(super) blob: String,
    pub(super) key: Id,
    pub(super) generation: u64,
    pub(super) length: u64,
    pub(super) digest: Digest,
    pub(super) staged_at: u64,
    pub(super) expires_at: u64,
}

/// The shared staged blob itself. The identifier is derived from the object
/// generation and payload digest, so only requests for the same verified
/// content share the physical file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Blob {
    pub(super) id: String,
    pub(super) key: Id,
    pub(super) generation: u64,
    pub(super) length: u64,
    pub(super) digest: Digest,
    pub(super) staged_at: u64,
    pub(super) expires_at: u64,
}

impl Hold {
    pub(super) fn matches(&self, asset: &Asset, length: u64, digest: Digest) -> bool {
        self.key == asset.key
            && self.generation == asset.generation
            && self.length == length
            && self.digest == digest
    }
}

impl Blob {
    pub(super) fn matches(&self, asset: &Asset, length: u64, digest: Digest) -> bool {
        self.key == asset.key
            && self.generation == asset.generation
            && self.length == length
            && self.digest == digest
    }
}

pub(super) fn load_hold(path: &Path) -> Result<Option<Hold>> {
    let Some(row) = read_optional(path, STAGE)? else {
        return Ok(None);
    };
    let [
        request,
        blob,
        key,
        generation,
        length,
        digest,
        staged_at,
        expires_at,
    ] = wire::fields(&row)?;
    let (key, generation, length, digest) = decode_identity(key, generation, length, digest)?;
    Ok(Some(Hold {
        request: wire::parsed(request, "stage request")?,
        blob: blob.to_owned(),
        key,
        generation,
        length,
        digest,
        staged_at: wire::number(staged_at, "stage timestamp")?,
        expires_at: wire::number(expires_at, "stage expiry")?,
    }))
}

pub(super) fn save_hold(path: &Path, hold: &Hold) -> Result<()> {
    wire::store(
        path,
        STAGE,
        &format!(
            "{}\t{}\t{}\t{}\t{}\n",
            hold.request,
            hold.blob,
            encode_identity(&hold.key, hold.generation, hold.length, hold.digest),
            hold.staged_at,
            hold.expires_at,
        ),
    )
}

pub(super) fn load_blob(path: &Path) -> Result<Option<Blob>> {
    let Some(row) = read_optional(path, BLOB)? else {
        return Ok(None);
    };
    let [id, key, generation, length, digest, staged_at, expires_at] = wire::fields(&row)?;
    let (key, generation, length, digest) = decode_identity(key, generation, length, digest)?;
    Ok(Some(Blob {
        id: id.to_owned(),
        key,
        generation,
        length,
        digest,
        staged_at: wire::number(staged_at, "blob stage timestamp")?,
        expires_at: wire::number(expires_at, "blob stage expiry")?,
    }))
}

pub(super) fn save_blob(path: &Path, blob: &Blob) -> Result<()> {
    wire::store(
        path,
        BLOB,
        &format!(
            "{}\t{}\t{}\t{}\n",
            blob.id,
            encode_identity(&blob.key, blob.generation, blob.length, blob.digest),
            blob.staged_at,
            blob.expires_at,
        ),
    )
}

pub(super) fn load_delivery(path: &Path) -> Result<Option<Delivered>> {
    decode_delivery(path, DELIVERY)
}

pub(super) fn load_intent(path: &Path) -> Result<Option<Delivered>> {
    decode_delivery(path, INTENT)
}

pub(super) fn save_delivery(path: &Path, receipt: &Delivered) -> Result<()> {
    encode_delivery(path, DELIVERY, receipt)
}

pub(super) fn save_intent(path: &Path, receipt: &Delivered) -> Result<()> {
    encode_delivery(path, INTENT, receipt)
}

fn encode_identity(key: &Id, generation: u64, length: u64, digest: Digest) -> String {
    format!("{key}\t{generation}\t{length}\t{digest}")
}

fn decode_identity(
    key: &str,
    generation: &str,
    length: &str,
    digest: &str,
) -> Result<(Id, u64, u64, Digest)> {
    let key = wire::parsed(key, "stage object key")?;
    let generation: u64 = wire::number(generation, "stage generation")?;
    if generation == 0 {
        return Err(Error::Corrupt("staged generation must be nonzero".into()));
    }
    let length = wire::number(length, "stage payload length")?;
    if length > crate::volume::MAX_PAYLOAD {
        return Err(Error::Corrupt(
            "staged payload length outside v1 bounds".into(),
        ));
    }
    Ok((
        key,
        generation,
        length,
        wire::parsed(digest, "stage digest")?,
    ))
}

fn decode_delivery(path: &Path, version: &str) -> Result<Option<Delivered>> {
    read_optional(path, version)?
        .map(|row| {
            let mut parts = row.splitn(3, '\t');
            let request = parts
                .next()
                .ok_or_else(|| Error::Corrupt("missing delivery request".into()))?;
            let destination = parts
                .next()
                .ok_or_else(|| Error::Corrupt("missing delivery destination".into()))?;
            let ticket = parts
                .next()
                .ok_or_else(|| Error::Corrupt("missing delivery content ticket".into()))?;
            Ok(Delivered {
                request: wire::parsed(request, "delivery request")?,
                destination: wire::parsed(destination, "delivery destination")?,
                ticket: decode_ticket(ticket)?,
            })
        })
        .transpose()
}

fn encode_delivery(path: &Path, version: &str, item: &Delivered) -> Result<()> {
    wire::store(
        path,
        version,
        &format!(
            "{}\t{}\t{}\n",
            item.request,
            item.destination,
            encode_ticket(&item.ticket)
        ),
    )
}

fn read_optional(path: &Path, header: &str) -> Result<Option<String>> {
    match wire::one_row(path, header) {
        Ok(row) => Ok(Some(row)),
        Err(error) if error.is_missing_file() => Ok(None),
        Err(error) => Err(error),
    }
}

fn encode_ticket(ticket: &ReadTicket) -> String {
    format!(
        "{}\t{}\t{}\t{}\t{}\t{}\t{}",
        ticket.asset.key,
        ticket.asset.generation,
        ticket.location.volume,
        ticket.location.offset,
        ticket.location.end,
        ticket.length,
        ticket.digest,
    )
}

fn decode_ticket(row: &str) -> Result<ReadTicket> {
    let [key, generation, volume, offset, end, length, digest] = wire::fields(row)?;
    let asset = Asset::new(
        wire::parsed(key, "receipt key")?,
        wire::number(generation, "receipt generation")?,
    )
    .map_err(|error| Error::Corrupt(error.to_string()))?;
    let location = crate::volume::Location::new(
        wire::parsed(volume, "receipt volume")?,
        wire::number(offset, "receipt offset")?,
        wire::number(end, "receipt end")?,
    )?;
    let length = wire::number(length, "receipt payload length")?;
    if length >= location.span() || length > crate::volume::MAX_PAYLOAD {
        return Err(Error::Corrupt(
            "receipt payload length is outside extent".into(),
        ));
    }
    Ok(ReadTicket {
        asset,
        location,
        length,
        digest: wire::parsed(digest, "receipt digest")?,
    })
}
