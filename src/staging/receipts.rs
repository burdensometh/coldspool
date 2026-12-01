use crate::{
    Asset, Error, Id, Result,
    retrieve::ByteRange,
    volume::{Location, ReadTicket},
    wire,
};
use std::path::Path;

const STAGE: &str = "COLD-SPOOL-STAGE-V1";
const DELIVERY: &str = "COLD-SPOOL-DELIVERY-V1";
const INTENT: &str = "COLD-SPOOL-DELIVERY-INTENT-V1";
const RANGE_STAGE: &str = "COLD-SPOOL-RANGE-STAGE-V1";
const RANGE_DELIVERY: &str = "COLD-SPOOL-RANGE-DELIVERY-V1";
const RANGE_INTENT: &str = "COLD-SPOOL-RANGE-DELIVERY-INTENT-V1";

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

/// Range receipts pin both the source object frame and the independently verified interval.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeStaged {
    pub request: Id,
    pub source: ReadTicket,
    pub range: ByteRange,
    pub result: ReadTicket,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeDelivered {
    pub request: Id,
    pub destination: Id,
    pub source: ReadTicket,
    pub range: ByteRange,
    pub result: ReadTicket,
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

pub(super) fn save_range_stage(path: &Path, receipt: &RangeStaged) -> Result<()> {
    let body = format!(
        "{}\n{}\n{}\n{}\n",
        receipt.request,
        encode_ticket(&receipt.source),
        encode_range(receipt.range),
        encode_ticket(&receipt.result),
    );
    wire::store(path, RANGE_STAGE, &body)
}

pub(super) fn load_range_stage(path: &Path) -> Result<Option<RangeStaged>> {
    let rows = match read_rows(path, RANGE_STAGE)? {
        Some(rows) => rows,
        None => return Ok(None),
    };
    let [request, source, interval, result] = rows.as_slice() else {
        return Err(Error::Corrupt(
            "range stage receipt must contain request, source, interval and result".into(),
        ));
    };
    Ok(Some(RangeStaged {
        request: wire::parsed(request, "range stage request")?,
        source: decode_ticket(source)?,
        range: decode_range(interval)?,
        result: decode_ticket(result)?,
    }))
}

pub(super) fn save_range_delivery(path: &Path, receipt: &RangeDelivered) -> Result<()> {
    wire::store(path, RANGE_DELIVERY, &range_delivery_body(receipt))
}

pub(super) fn load_range_delivery(path: &Path) -> Result<Option<RangeDelivered>> {
    decode_range_delivery(path, RANGE_DELIVERY)
}

pub(super) fn save_range_intent(path: &Path, receipt: &RangeDelivered) -> Result<()> {
    wire::store(path, RANGE_INTENT, &range_delivery_body(receipt))
}

pub(super) fn load_range_intent(path: &Path) -> Result<Option<RangeDelivered>> {
    decode_range_delivery(path, RANGE_INTENT)
}

fn decode_range_delivery(path: &Path, version: &str) -> Result<Option<RangeDelivered>> {
    let rows = match read_rows(path, version)? {
        Some(rows) => rows,
        None => return Ok(None),
    };
    let [request, destination, source, interval, result] = rows.as_slice() else {
        return Err(Error::Corrupt(
            "range delivery receipt must contain request, destination, source, interval and result"
                .into(),
        ));
    };
    Ok(Some(RangeDelivered {
        request: wire::parsed(request, "range delivery request")?,
        destination: wire::parsed(destination, "range delivery destination")?,
        source: decode_ticket(source)?,
        range: decode_range(interval)?,
        result: decode_ticket(result)?,
    }))
}

fn read_rows(path: &Path, header: &str) -> Result<Option<Vec<String>>> {
    match wire::rows(path, header) {
        Ok(rows) => Ok(Some(rows)),
        Err(error) if error.is_missing_file() => Ok(None),
        Err(error) => Err(error),
    }
}

fn range_delivery_body(receipt: &RangeDelivered) -> String {
    format!(
        "{}\n{}\n{}\n{}\n{}\n",
        receipt.request,
        receipt.destination,
        encode_ticket(&receipt.source),
        encode_range(receipt.range),
        encode_ticket(&receipt.result),
    )
}

fn encode_range(range: ByteRange) -> String {
    format!("{}..{}", range.start, range.end)
}

fn decode_range(row: &str) -> Result<ByteRange> {
    row.parse()
}

/// Require that a range receipt's result ticket matches the interval taken from its source.
pub(super) fn check_range_integrity(receipt: &RangeStaged) -> Result<()> {
    check_range_parts(&receipt.source, receipt.range, &receipt.result)
}

pub(super) fn check_delivery_range_integrity(receipt: &RangeDelivered) -> Result<()> {
    check_range_parts(&receipt.source, receipt.range, &receipt.result)
}

fn check_range_parts(
    source: &ReadTicket,
    range: ByteRange,
    result: &ReadTicket,
) -> Result<()> {
    range.check_bounds(source.length)?;
    // The interval result is the same bytes taken from the pinned frame: it must keep the
    // object identity and physical position, while its length is the interval length.
    if result.asset != source.asset
        || result.location != source.location
        || result.length != range.len()
    {
        return Err(Error::Corrupt(
            "range receipt result is inconsistent with its source ticket".into(),
        ));
    }
    Ok(())
}
