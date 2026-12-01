use crate::{
    Asset, Error, Id, Result, Tier,
    volume::{Location, ReadTicket},
    wire,
};
use std::{fmt::Write, path::Path};

const PLAN_V1: &str = "COLD-SPOOL-REPAIR-PLAN-V1";
const PLAN: &str = "COLD-SPOOL-REPAIR-PLAN-V2";
const RECEIPT_V1: &str = "COLD-SPOOL-REPAIR-RECEIPT-V1";
const RECEIPT: &str = "COLD-SPOOL-REPAIR-RECEIPT-V2";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairKind {
    Move,
    Replica,
}

impl RepairKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Move => "move",
            Self::Replica => "replica",
        }
    }

    fn parse(text: &str) -> Result<Self> {
        match text {
            "move" => Ok(Self::Move),
            "replica" => Ok(Self::Replica),
            _ => Err(Error::Corrupt(format!("unknown repair kind {text:?}"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub operation: Id,
    pub kind: RepairKind,
    pub source: ReadTicket,
    pub destination: ReadTicket,
    pub tier: Tier,
}

pub(super) struct Plan {
    pub(super) operation: Id,
    pub(super) kind: RepairKind,
    pub(super) source: ReadTicket,
    pub(super) destination: Id,
    pub(super) tier: Tier,
    pub(super) archived_at: u64,
}

pub(super) fn save_plan(path: &Path, item: &Plan) -> Result<()> {
    let mut body = format!(
        "{}\t{}\t{}\t{}\t{}\n",
        item.operation,
        item.kind.as_str(),
        item.tier,
        item.destination,
        item.archived_at
    );
    write_ticket(&mut body, &item.source);
    wire::store(path, PLAN, &body)
}

pub(super) fn load_plan(path: &Path) -> Result<Option<Plan>> {
    let Some((header, rows)) = optional_rows_versions(path, &[PLAN, PLAN_V1])? else {
        return Ok(None);
    };
    let [identity, source] = rows.as_slice() else {
        return Err(Error::Corrupt("repair plan must contain one source".into()));
    };
    // Legacy V1 plans predate replica repairs and always describe a preferred move.
    let (operation, kind, tier, destination, archived_at) = if header == PLAN {
        let [operation, kind, tier, destination, archived_at] = wire::fields(identity)?;
        (
            operation,
            RepairKind::parse(kind)?,
            tier,
            destination,
            archived_at,
        )
    } else {
        let [operation, tier, destination, archived_at] = wire::fields(identity)?;
        (operation, RepairKind::Move, tier, destination, archived_at)
    };
    Ok(Some(Plan {
        operation: wire::parsed(operation, "repair operation")?,
        kind,
        source: read_ticket(source)?,
        destination: wire::parsed(destination, "repair destination")?,
        tier: wire::parsed(tier, "repair archive tier")?,
        archived_at: wire::number(archived_at, "source archive timestamp")?,
    }))
}

pub(super) fn save_receipt(path: &Path, item: &Receipt) -> Result<()> {
    let mut body = format!(
        "{}\t{}\t{}\n",
        item.operation,
        item.kind.as_str(),
        item.tier
    );
    write_ticket(&mut body, &item.source);
    write_ticket(&mut body, &item.destination);
    wire::store(path, RECEIPT, &body)
}

pub(super) fn load_receipt(path: &Path) -> Result<Option<Receipt>> {
    let Some((header, rows)) = optional_rows_versions(path, &[RECEIPT, RECEIPT_V1])? else {
        return Ok(None);
    };
    let [identity, source, destination] = rows.as_slice() else {
        return Err(Error::Corrupt(
            "repair receipt must contain both source and destination".into(),
        ));
    };
    let (operation, kind, tier) = if header == RECEIPT {
        let [operation, kind, tier] = wire::fields(identity)?;
        (operation, RepairKind::parse(kind)?, tier)
    } else {
        let [operation, tier] = wire::fields(identity)?;
        // Legacy V1 receipts only existed for preferred-location moves.
        (operation, RepairKind::Move, tier)
    };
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
        kind,
        source,
        destination,
        tier: wire::parsed(tier, "repair archive tier")?,
    }))
}

fn optional_rows_versions(
    path: &Path,
    headers: &'static [&'static str],
) -> Result<Option<(&'static str, Vec<String>)>> {
    for header in headers {
        match wire::rows(path, header) {
            Ok(rows) => return Ok(Some((*header, rows))),
            // A version marker mismatch is reported as corruption; try the next
            // accepted version. Checksum failures keep different wording and surface.
            Err(Error::Corrupt(message))
                if message.starts_with("expected ") && message.contains(" in ") =>
            {
                continue;
            }
            Err(error) if error.is_missing_file() => return Ok(None),
            Err(error) => return Err(error),
        }
    }
    Ok(None)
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
