use crate::{
    Asset, Error, Id, Result,
    volume::{Location, ReadTicket},
    wire,
};
use std::path::Path;

const STAGE: &str = "COLD-SPOOL-STAGE-V1";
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

pub(super) fn load_stage(path: &Path) -> Result<Option<Staged>> {
    read_optional(path, STAGE)?
        .map(|row| {
            let (request, ticket) = row
                .split_once('\t')
                .ok_or_else(|| Error::Corrupt("incomplete stage receipt".into()))?;
            Ok(Staged {
                request: wire::parsed(request, "stage request")?,
                ticket: decode_ticket(ticket)?,
            })
        })
        .transpose()
}

pub(super) fn save_stage(path: &Path, receipt: &Staged) -> Result<()> {
    wire::store(
        path,
        STAGE,
        &format!("{}\t{}\n", receipt.request, encode_ticket(&receipt.ticket)),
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
    let location = Location::new(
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
