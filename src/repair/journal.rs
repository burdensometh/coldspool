use crate::{
    Asset, Digest, Error, Id, Result, Tier,
    volume::{Location, ReadTicket},
    wire,
};
use std::{fmt::Write, path::Path};

const PLAN: &str = "COLD-SPOOL-REPAIR-PLAN-V1";
const RECEIPT: &str = "COLD-SPOOL-REPAIR-RECEIPT-V1";
const TRIM_PLAN: &str = "COLD-SPOOL-REPAIR-TRIM-PLAN-V1";
const TRIM_RECEIPT: &str = "COLD-SPOOL-REPAIR-TRIM-RECEIPT-V1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub operation: Id,
    pub source: ReadTicket,
    pub destination: ReadTicket,
    pub tier: Tier,
}

/// The durable record of a manual tail cleanup. `offset` is the truncation point, which is the
/// committed watermark; `bytes` and `digest` describe exactly the bytes removed above it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrimReceipt {
    pub operation: Id,
    pub volume: Id,
    pub offset: u64,
    pub bytes: u64,
    pub digest: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TrimPlan {
    pub(super) operation: Id,
    pub(super) volume: Id,
    pub(super) offset: u64,
    pub(super) bytes: u64,
    pub(super) digest: Digest,
}

impl TrimPlan {
    pub(super) fn receipt(&self) -> TrimReceipt {
        TrimReceipt {
            operation: self.operation.clone(),
            volume: self.volume.clone(),
            offset: self.offset,
            bytes: self.bytes,
            digest: self.digest,
        }
    }
}

pub(super) struct Plan {
    pub(super) operation: Id,
    pub(super) source: ReadTicket,
    pub(super) destination: Id,
    pub(super) tier: Tier,
    pub(super) archived_at: u64,
}

pub(super) fn save_plan(path: &Path, item: &Plan) -> Result<()> {
    let mut body = format!(
        "{}\t{}\t{}\t{}\n",
        item.operation, item.tier, item.destination, item.archived_at
    );
    write_ticket(&mut body, &item.source);
    wire::store(path, PLAN, &body)
}

pub(super) fn load_plan(path: &Path) -> Result<Option<Plan>> {
    let Some(rows) = optional_rows(path, PLAN)? else {
        return Ok(None);
    };
    let [identity, source] = rows.as_slice() else {
        return Err(Error::Corrupt("repair plan must contain one source".into()));
    };
    let [operation, tier, destination, archived_at] = wire::fields(identity)?;
    Ok(Some(Plan {
        operation: wire::parsed(operation, "repair operation")?,
        source: read_ticket(source)?,
        destination: wire::parsed(destination, "repair destination")?,
        tier: wire::parsed(tier, "repair archive tier")?,
        archived_at: wire::number(archived_at, "source archive timestamp")?,
    }))
}

pub(super) fn save_receipt(path: &Path, item: &Receipt) -> Result<()> {
    let mut body = format!("{}\t{}\n", item.operation, item.tier);
    write_ticket(&mut body, &item.source);
    write_ticket(&mut body, &item.destination);
    wire::store(path, RECEIPT, &body)
}

pub(super) fn load_receipt(path: &Path) -> Result<Option<Receipt>> {
    let Some(rows) = optional_rows(path, RECEIPT)? else {
        return Ok(None);
    };
    let [identity, source, destination] = rows.as_slice() else {
        return Err(Error::Corrupt(
            "repair receipt must contain both source and destination".into(),
        ));
    };
    let [operation, tier] = wire::fields(identity)?;
    let source = read_ticket(source)?;
    let destination = read_ticket(destination)?;
    if source.asset != destination.asset
        || source.digest != destination.digest
        || source.length != destination.length
        || source.location.volume == destination.location.volume
    {
        return Err(Error::Corrupt(
            "repair receipt does not match source and destination".into(),
        ));
    }
    Ok(Some(Receipt {
        operation: wire::parsed(operation, "repair operation")?,
        source,
        destination,
        tier: wire::parsed(tier, "repair archive tier")?,
    }))
}

fn optional_rows(path: &Path, header: &str) -> Result<Option<Vec<String>>> {
    match wire::rows(path, header) {
        Ok(rows) => Ok(Some(rows)),
        Err(error) if error.is_missing_file() => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn save_trim_plan(path: &Path, item: &TrimPlan) -> Result<()> {
    wire::store(
        path,
        TRIM_PLAN,
        &format!(
            "{}\t{}\t{}\t{}\t{}\n",
            item.operation, item.volume, item.offset, item.bytes, item.digest
        ),
    )
}

pub(super) fn load_trim_plan(path: &Path) -> Result<Option<TrimPlan>> {
    let Some(rows) = optional_rows(path, TRIM_PLAN)? else {
        return Ok(None);
    };
    let [row] = rows.as_slice() else {
        return Err(Error::Corrupt(
            "trim plan must contain one identity row".into(),
        ));
    };
    let [operation, volume, offset, bytes, digest] = wire::fields(row)?;
    Ok(Some(TrimPlan {
        operation: wire::parsed(operation, "trim operation")?,
        volume: wire::parsed(volume, "trim volume")?,
        offset: wire::number(offset, "trim offset")?,
        bytes: wire::number(bytes, "trim bytes")?,
        digest: wire::parsed(digest, "trim digest")?,
    }))
}

pub(super) fn save_trim_receipt(path: &Path, item: &TrimReceipt) -> Result<()> {
    wire::store(
        path,
        TRIM_RECEIPT,
        &format!(
            "{}\t{}\t{}\t{}\t{}\n",
            item.operation, item.volume, item.offset, item.bytes, item.digest
        ),
    )
}

pub(super) fn load_trim_receipt(path: &Path) -> Result<Option<TrimReceipt>> {
    let Some(rows) = optional_rows(path, TRIM_RECEIPT)? else {
        return Ok(None);
    };
    let [row] = rows.as_slice() else {
        return Err(Error::Corrupt(
            "trim receipt must contain one identity row".into(),
        ));
    };
    let [operation, volume, offset, bytes, digest] = wire::fields(row)?;
    Ok(Some(TrimReceipt {
        operation: wire::parsed(operation, "trim operation")?,
        volume: wire::parsed(volume, "trim volume")?,
        offset: wire::number(offset, "trim offset")?,
        bytes: wire::number(bytes, "trim bytes")?,
        digest: wire::parsed(digest, "trim digest")?,
    }))
}

fn write_ticket(body: &mut String, ticket: &ReadTicket) {
    let location = &ticket.location;
    writeln!(
        body,
        "{}\t{}\t{}\t{}\t{}\t{}\t{}",
        ticket.asset.key,
        ticket.asset.generation,
        location.volume,
        location.offset,
        location.end,
        ticket.length,
        ticket.digest,
    )
    .expect("string write");
}

fn read_ticket(row: &str) -> Result<ReadTicket> {
    let [key, generation, volume, offset, end, length, digest] = wire::fields(row)?;
    let asset = Asset::new(
        wire::parsed(key, "repair object")?,
        wire::number(generation, "repair generation")?,
    )
    .map_err(|error| Error::Corrupt(error.to_string()))?;
    let location = Location::new(
        wire::parsed(volume, "repair volume")?,
        wire::number(offset, "repair offset")?,
        wire::number(end, "repair end")?,
    )?;
    let length = wire::number(length, "repair payload length")?;
    if length >= location.span() || length > crate::volume::MAX_PAYLOAD {
        return Err(Error::Corrupt(
            "repair payload length is outside extent".into(),
        ));
    }
    Ok(ReadTicket {
        asset,
        location,
        length,
        digest: wire::parsed(digest, "repair digest")?,
    })
}
