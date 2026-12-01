use crate::{
    Asset, Error, Id, Result, Tier,
    volume::{Location, ReadTicket},
    wire,
};
use std::{fmt::Write, path::Path};

const PLAN: &str = "COLD-SPOOL-REPAIR-PLAN-V1";
const RECEIPT: &str = "COLD-SPOOL-REPAIR-RECEIPT-V1";
const CANCELLATION: &str = "COLD-SPOOL-REPAIR-CANCELLATION-V1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub operation: Id,
    pub source: ReadTicket,
    pub destination: ReadTicket,
    pub tier: Tier,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cancellation {
    pub operation: Id,
    pub source: ReadTicket,
    pub destination: Id,
    pub tier: Tier,
    /// Ticket of the sealed but unpublished copy, or `None` when the repair
    /// stopped before its destination held any bytes.
    pub abandoned: Option<ReadTicket>,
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

pub(super) fn save_cancellation(path: &Path, item: &Cancellation) -> Result<()> {
    let mut body = format!("{}\t{}\t{}\n", item.operation, item.tier, item.destination);
    write_ticket(&mut body, &item.source);
    match &item.abandoned {
        Some(ticket) => write_ticket(&mut body, ticket),
        None => body.push_str("-\n"),
    }
    wire::store(path, CANCELLATION, &body)
}

pub(super) fn load_cancellation(path: &Path) -> Result<Option<Cancellation>> {
    let Some(rows) = optional_rows(path, CANCELLATION)? else {
        return Ok(None);
    };
    let [identity, source, abandoned] = rows.as_slice() else {
        return Err(Error::Corrupt(
            "repair cancellation must contain one source and one destination row".into(),
        ));
    };
    let [operation, tier, destination] = wire::fields(identity)?;
    let abandoned = if abandoned == "-" {
        None
    } else {
        Some(read_ticket(abandoned)?)
    };
    let cancellation = Cancellation {
        operation: wire::parsed(operation, "repair operation")?,
        source: read_ticket(source)?,
        destination: wire::parsed(destination, "repair destination")?,
        tier: wire::parsed(tier, "repair archive tier")?,
        abandoned,
    };
    if let Some(ticket) = &cancellation.abandoned {
        if ticket.asset != cancellation.source.asset
            || ticket.digest != cancellation.source.digest
            || ticket.length != cancellation.source.length
            || ticket.location.volume != cancellation.destination
            || ticket.location.volume == cancellation.source.location.volume
        {
            return Err(Error::Corrupt(
                "repair cancellation abandoned ticket does not match its source".into(),
            ));
        }
    }
    Ok(Some(cancellation))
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
