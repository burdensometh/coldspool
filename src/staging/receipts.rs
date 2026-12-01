use crate::{
    Asset, Error, Id, Result,
    volume::{Location, ReadTicket},
    wire,
};
use std::path::Path;

const STAGE_V1: &str = "COLD-SPOOL-STAGE-V1";
const STAGE_V2: &str = "COLD-SPOOL-STAGE-V2";
const DELIVERY_V1: &str = "COLD-SPOOL-DELIVERY-V1";
const DELIVERY_V2: &str = "COLD-SPOOL-DELIVERY-V2";
const INTENT_V1: &str = "COLD-SPOOL-DELIVERY-INTENT-V1";
const INTENT_V2: &str = "COLD-SPOOL-DELIVERY-INTENT-V2";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Staged {
    pub request: Id,
    /// Ticket pinned when the request was enqueued.
    pub ticket: ReadTicket,
    /// Ticket naming the volume and extent that actually supplied the bytes.
    pub served: ReadTicket,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivered {
    pub request: Id,
    pub destination: Id,
    /// Ticket pinned when the request was enqueued.
    pub ticket: ReadTicket,
    /// Ticket naming the volume and extent that actually supplied the bytes.
    pub served: ReadTicket,
}

pub(super) fn load_stage(path: &Path) -> Result<Option<Staged>> {
    // V2 headers carry the V1 strings as a prefix, so they must be tried first.
    read_optional_headers(path, &[STAGE_V2, STAGE_V1])?
        .map(|(header, row)| {
            let (request, rest) = row
                .split_once('\t')
                .ok_or_else(|| Error::Corrupt("incomplete stage receipt".into()))?;
            let request = wire::parsed(request, "stage request")?;
            if header == STAGE_V2 {
                let (pinned, served) = split_two_tickets(rest)?;
                Ok(Staged {
                    request,
                    ticket: decode_ticket(pinned)?,
                    served: decode_ticket(served)?,
                })
            } else {
                let ticket = decode_ticket(rest)?;
                Ok(Staged {
                    request,
                    served: ticket.clone(),
                    ticket,
                })
            }
        })
        .transpose()
}

pub(super) fn save_stage(path: &Path, receipt: &Staged) -> Result<()> {
    wire::store(
        path,
        STAGE_V2,
        &format!(
            "{}\t{}\t{}\n",
            receipt.request,
            encode_ticket(&receipt.ticket),
            encode_ticket(&receipt.served),
        ),
    )
}

pub(super) fn load_delivery(path: &Path) -> Result<Option<Delivered>> {
    // V2 headers carry the V1 strings as a prefix, so they must be tried first.
    decode_delivery(path, &[DELIVERY_V2, DELIVERY_V1])
}

pub(super) fn load_intent(path: &Path) -> Result<Option<Delivered>> {
    // V2 headers carry the V1 strings as a prefix, so they must be tried first.
    decode_delivery(path, &[INTENT_V2, INTENT_V1])
}

pub(super) fn save_delivery(path: &Path, receipt: &Delivered) -> Result<()> {
    encode_delivery(path, DELIVERY_V2, receipt)
}

pub(super) fn save_intent(path: &Path, receipt: &Delivered) -> Result<()> {
    encode_delivery(path, INTENT_V2, receipt)
}

fn decode_delivery(path: &Path, headers: &'static [&'static str]) -> Result<Option<Delivered>> {
    read_optional_headers(path, headers)?
        .map(|(header, row)| {
            let boundary = row
                .char_indices()
                .filter(|(_, character)| *character == '\t')
                .nth(1)
                .map(|(index, _)| index)
                .ok_or_else(|| Error::Corrupt("missing delivery content ticket".into()))?;
            let head = &row[..boundary];
            let rest = &row[boundary + 1..];
            let [request, destination] = wire::fields(head)?;
            let request = wire::parsed(request, "delivery request")?;
            let destination = wire::parsed(destination, "delivery destination")?;
            if header == DELIVERY_V2 || header == INTENT_V2 {
                let (pinned, served) = split_two_tickets(rest)?;
                Ok(Delivered {
                    request,
                    destination,
                    ticket: decode_ticket(pinned)?,
                    served: decode_ticket(served)?,
                })
            } else {
                let ticket = decode_ticket(rest)?;
                Ok(Delivered {
                    request,
                    destination,
                    served: ticket.clone(),
                    ticket,
                })
            }
        })
        .transpose()
}

fn encode_delivery(path: &Path, version: &str, item: &Delivered) -> Result<()> {
    wire::store(
        path,
        version,
        &format!(
            "{}\t{}\t{}\t{}\n",
            item.request,
            item.destination,
            encode_ticket(&item.ticket),
            encode_ticket(&item.served),
        ),
    )
}

fn read_optional_headers(
    path: &Path,
    headers: &'static [&'static str],
) -> Result<Option<(&'static str, String)>> {
    for header in headers {
        match wire::rows(path, header) {
            Ok(mut rows) => {
                if rows.len() != 1 {
                    return Err(Error::Corrupt(format!(
                        "expected one row in {}",
                        path.display()
                    )));
                }
                return Ok(Some((*header, rows.remove(0))));
            }
            // A wrong version marker is reported as corruption, but the next accepted
            // version may match. Checksum and structural failures keep their exact
            // wording, so they are not swallowed here.
            Err(Error::Corrupt(message))
                if message.starts_with("expected ") && message.contains(" in ") =>
            {
                continue;
            }
            Err(error) if error.is_missing_file() => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

fn split_two_tickets(row: &str) -> Result<(&str, &str)> {
    // Two seven-field tickets joined by a tab: the boundary is the 7th separator
    // (zero-based index 6), immediately after the final field of the first ticket.
    let boundary = row
        .char_indices()
        .filter(|(_, character)| *character == '\t')
        .nth(6)
        .map(|(index, _)| index)
        .ok_or_else(|| Error::Corrupt("receipt must hold two content tickets".into()))?;
    Ok((&row[..boundary], &row[boundary + 1..]))
}

fn fields_seven(row: &str) -> Result<[&str; 7]> {
    let parts: Vec<&str> = row.split('\t').collect();
    parts
        .try_into()
        .map_err(|_| Error::Corrupt("receipt ticket must contain seven fields".into()))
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
    let [key, generation, volume, offset, end, length, digest] = fields_seven(row)?;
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
