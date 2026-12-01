use super::{ByteRange, Request, State};
use crate::{
    Asset, Digest, Error, Id, Result,
    volume::{Location, ReadTicket},
    wire,
};
use std::{collections::BTreeSet, fmt::Write, path::Path};

const HEADER: &str = "COLD-SPOOL-RETRIEVE-V1";
const FULL_FIELDS: usize = 14;
const RANGE_FIELDS: usize = FULL_FIELDS + 3;

#[derive(Default)]
pub(super) struct Queue {
    pub(super) entries: Vec<Request>,
}

impl Queue {
    pub(super) fn find(&self, id: &Id) -> Option<&Request> {
        self.entries.iter().find(|item| item.id == *id)
    }

    pub(super) fn get(&self, id: &Id) -> Result<&Request> {
        self.find(id)
            .ok_or_else(|| Error::Missing(format!("retrieve request {id}")))
    }

    pub(super) fn get_mut(&mut self, id: &Id) -> Result<&mut Request> {
        self.entries
            .iter_mut()
            .find(|item| item.id == *id)
            .ok_or_else(|| Error::Missing(format!("retrieve request {id}")))
    }
}

pub(super) fn load(path: &Path) -> Result<Queue> {
    let rows = match wire::rows(path, HEADER) {
        Ok(rows) => rows,
        Err(error) if error.is_missing_file() => return Ok(Queue::default()),
        Err(error) => return Err(error),
    };
    let mut queue = Queue::default();
    let mut ids = BTreeSet::new();
    let mut destinations = BTreeSet::new();
    let mut previous = 0;
    for row in rows {
        let request = decode(&row)?;
        if request.sequence <= previous {
            return Err(Error::Corrupt("out-of-order retrieve queue".into()));
        }
        if !ids.insert(request.id.clone()) || !destinations.insert(request.destination.clone()) {
            return Err(Error::Corrupt(
                "duplicate retrieve identifier or destination".into(),
            ));
        }
        previous = request.sequence;
        queue.entries.push(request);
    }
    Ok(queue)
}

pub(super) fn save(path: &Path, queue: &Queue) -> Result<()> {
    let mut body = String::new();
    for item in &queue.entries {
        let ticket = &item.ticket;
        let location = &ticket.location;
        let detail = match &item.state {
            State::Failed(error) => error.replace(['\t', '\r', '\n'], " "),
            _ => "-".into(),
        };
        let _ = write!(
            body,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{detail}",
            item.id,
            item.sequence,
            item.destination,
            item.tier,
            item.state,
            item.attempts,
            ticket.asset.key,
            ticket.asset.generation,
            location.volume,
            location.offset,
            location.end,
            ticket.length,
            ticket.digest,
        );
        if let Some(range) = item.range {
            let range_digest = item
                .range_digest
                .map_or("-".to_owned(), |digest| digest.to_string());
            let _ = write!(
                body,
                "\t{}\t{}\t{range_digest}",
                range.start,
                range.end,
            );
        }
        body.push('\n');
    }
    wire::store(path, HEADER, &body)
}

fn decode(row: &str) -> Result<Request> {
    let columns: Vec<&str> = row.split('\t').collect();
    let range = match columns.len() {
        FULL_FIELDS => None,
        RANGE_FIELDS => {
            let start = wire::number(columns[FULL_FIELDS], "range start")?;
            let end = wire::number(columns[FULL_FIELDS + 1], "range end")?;
            let interval = ByteRange::new(start, end)?;
            let digest_text = columns[FULL_FIELDS + 2];
            // A dash marks an accepted request whose interval has not been staged yet.
            let digest = if digest_text == "-" {
                None
            } else {
                Some(wire::parsed::<Digest>(digest_text, "range digest")?)
            };
            Some((interval, digest))
        }
        other => {
            return Err(Error::Corrupt(format!(
                "retrieve queue row has {other} fields"
            )));
        }
    };
    let base = columns[..FULL_FIELDS].join("\t");
    let [
        id,
        sequence,
        destination,
        tier,
        status,
        attempts,
        key,
        generation,
        volume,
        offset,
        end,
        length,
        digest,
        detail,
    ] = wire::fields(&base)?;
    let state = match (status, detail) {
        ("pending", "-") => State::Pending,
        ("staged", "-") => State::Staged,
        ("delivered", "-") => State::Delivered,
        ("cancelled", "-") => State::Cancelled,
        ("failed", message) if !message.is_empty() => State::Failed(message.into()),
        _ => return Err(Error::Corrupt(format!("invalid retrieve status for {id}"))),
    };
    let asset = Asset::new(
        wire::parsed(key, "queued object")?,
        wire::number(generation, "queued generation")?,
    )
    .map_err(|error| Error::Corrupt(error.to_string()))?;
    let location = Location::new(
        wire::parsed(volume, "queued volume")?,
        wire::number(offset, "queued offset")?,
        wire::number(end, "queued end")?,
    )?;
    let length = wire::number(length, "queued payload length")?;
    if length >= location.span() || length > crate::volume::MAX_PAYLOAD {
        return Err(Error::Corrupt(format!(
            "invalid payload length for request {id}"
        )));
    }
    let ticket = ReadTicket {
        asset,
        location,
        length,
        digest: wire::parsed(digest, "queued digest")?,
    };
    let (range, range_digest) = match range {
        Some((interval, stored)) => {
            interval.check_bounds(length)?;
            (Some(interval), stored)
        }
        None => (None, None),
    };
    Ok(Request {
        id: wire::parsed(id, "request id")?,
        destination: wire::parsed(destination, "request destination")?,
        sequence: wire::number(sequence, "request sequence")?,
        tier: wire::parsed(tier, "request priority")?,
        attempts: wire::number(attempts, "request attempts")?,
        ticket,
        range,
        range_digest,
        state,
    })
}
