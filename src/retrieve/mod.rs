mod queue;
mod schedule;

use crate::{
    Digest, Error, Fault, Id, Result, Spool, Tier,
    staging::Delivered,
    volume::{Drive, ReadTicket, Trace},
};
use std::{fmt, str::FromStr};

pub use schedule::schedule;

/// A byte interval of an archived object payload, start inclusive and end exclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    pub fn new(start: u64, end: u64) -> Result<Self> {
        if end <= start {
            return Err(Error::Invalid(
                "byte range must be non-empty with start < end".into(),
            ));
        }
        Ok(Self { start, end })
    }

    pub fn len(self) -> u64 {
        self.end - self.start
    }

    /// The interval must be a non-empty interval fully inside an object of `object_length`.
    pub fn check_bounds(self, object_length: u64) -> Result<()> {
        if self.start >= self.end || self.end > object_length {
            return Err(Error::Invalid(format!(
                "byte range {}..{} falls outside the {object_length}-byte object",
                self.start, self.end
            )));
        }
        Ok(())
    }

    pub fn slice<'a>(self, bytes: &'a [u8]) -> &'a [u8] {
        &bytes[self.start as usize..self.end as usize]
    }

    /// A ticket describing only the requested bytes, independently of the source object ticket.
    pub fn delivery_ticket(self, source: &ReadTicket, range_digest: Digest) -> ReadTicket {
        ReadTicket {
            asset: source.asset.clone(),
            location: source.location.clone(),
            length: self.len(),
            digest: range_digest,
        }
    }
}

impl fmt::Display for ByteRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}..{}", self.start, self.end)
    }
}

impl FromStr for ByteRange {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        let (start, end) = text
            .split_once("..")
            .ok_or_else(|| Error::Invalid(format!("expected START..END byte range, got {text:?}")))?;
        let start = start
            .parse()
            .map_err(|_| Error::Invalid(format!("range start {start:?} is not a number")))?;
        let end = end
            .parse()
            .map_err(|_| Error::Invalid(format!("range end {end:?} is not a number")))?;
        Self::new(start, end)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    Pending,
    Staged,
    Failed(String),
    Delivered,
    Cancelled,
}

impl State {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Delivered | Self::Cancelled)
    }
}

impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Pending => "pending",
            Self::Staged => "staged",
            Self::Failed(_) => "failed",
            Self::Delivered => "delivered",
            Self::Cancelled => "cancelled",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub id: Id,
    pub sequence: u64,
    pub destination: Id,
    pub tier: Tier,
    /// Ticket of the pinned source frame: generation, physical position and full object digest.
    pub ticket: ReadTicket,
    /// Requested payload interval. `None` is a v1 whole-object request.
    pub range: Option<ByteRange>,
    /// SHA-256 of the requested interval's bytes, set when the interval is first pinned.
    pub range_digest: Option<Digest>,
    pub state: State,
    pub attempts: u64,
}

impl Request {
    pub fn is_range(&self) -> bool {
        self.range.is_some()
    }

    /// Ticket describing the bytes that are staged and delivered to the destination.
    pub fn delivery_ticket(&self) -> ReadTicket {
        match (self.range, &self.range_digest) {
            (Some(range), Some(digest)) => range.delivery_ticket(&self.ticket, *digest),
            _ => self.ticket.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Work {
    pub request: Id,
    pub state: State,
}

#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub results: Vec<Work>,
    pub trace: Trace,
}

impl Batch {
    pub fn failed(&self) -> usize {
        self.results
            .iter()
            .filter(|work| matches!(work.state, State::Failed(_)))
            .count()
    }
}

impl Spool {
    pub fn enqueue(
        &self,
        id: &Id,
        key: &Id,
        destination: &Id,
        tier: Option<Tier>,
    ) -> Result<Request> {
        self.enqueue_range(id, key, destination, tier, None)
    }

    /// Enqueue a partial-object retrieval. The interval is start-inclusive and end-exclusive, must
    /// be non-empty and lie completely inside the pinned object. An out-of-bounds request is
    /// rejected before any queue or destination state is written.
    pub fn enqueue_range(
        &self,
        id: &Id,
        key: &Id,
        destination: &Id,
        tier: Option<Tier>,
        range: Option<ByteRange>,
    ) -> Result<Request> {
        let mut queue = self.load_queue()?;
        if let Some(current) = queue.find(id) {
            if current.ticket.asset.key != *key
                || current.destination != *destination
                || current.range != range
                || tier.is_some_and(|value| value != current.tier)
            {
                return Err(Error::Conflict(format!(
                    "request {id} has different original arguments"
                )));
            }
            return Ok(current.clone());
        }
        if let Some(owner) = queue
            .entries
            .iter()
            .find(|item| item.destination == *destination)
        {
            return Err(Error::Conflict(format!(
                "destination {destination} belongs to {}",
                owner.id
            )));
        }
        let catalog = self.catalog()?;
        let entry = catalog.latest(key)?;
        if let Some(range) = range {
            range.check_bounds(entry.length)?;
        }
        let sequence = queue
            .entries
            .last()
            .map_or(0, |item| item.sequence)
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("retrieve queue sequence exhausted".into()))?;
        let item = Request {
            id: id.clone(),
            destination: destination.clone(),
            sequence,
            tier: tier.unwrap_or(entry.tier),
            ticket: entry.ticket(),
            range,
            range_digest: None,
            state: State::Pending,
            attempts: 0,
        };
        queue.entries.push(item.clone());
        self.save_queue(&queue)?;
        Ok(item)
    }

    pub fn request(&self, id: &Id) -> Result<Request> {
        self.load_queue()?.get(id).cloned()
    }

    pub fn requests(&self) -> Result<Vec<Request>> {
        self.load_queue().map(|queue| queue.entries)
    }

    pub fn pending_order(&self, limit: usize) -> Result<Vec<Request>> {
        if limit == 0 {
            return Err(Error::Invalid("run limit must be positive".into()));
        }
        let queue = self.load_queue()?;
        Ok(schedule(&queue.entries)
            .into_iter()
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn stage_pending(&self, limit: usize, fault: Fault) -> Result<Batch> {
        let work = self.pending_order(limit)?;
        let mut queue = self.load_queue()?;
        let mut drive = Drive::new(self.config().drive.clone());
        let mut batch = Batch::default();
        for item in work {
            let current = queue.get_mut(&item.id)?;
            let staged = self.stage_one(&item, &mut drive, fault);
            current.state = match staged {
                Ok(range_digest) => {
                    current.range_digest = range_digest;
                    State::Staged
                }
                Err(Error::Interrupted(point)) => return Err(Error::Interrupted(point)),
                Err(error) => State::Failed(error.to_string()),
            };
            current.attempts = current.attempts.checked_add(1).ok_or_else(|| {
                Error::Conflict(format!("attempt count exhausted for {}", current.id))
            })?;
            batch.results.push(Work {
                request: current.id.clone(),
                state: current.state.clone(),
            });
            self.save_queue(&queue)?;
        }
        drive.unmount();
        batch.trace = drive.into_trace();
        Ok(batch)
    }

    fn stage_one(
        &self,
        item: &Request,
        drive: &mut Drive,
        fault: Fault,
    ) -> Result<Option<Digest>> {
        match item.range {
            Some(range) => {
                if let Some((_, digest)) =
                    self.staged_range(&item.id, &item.destination, &item.ticket, range)?
                {
                    return Ok(Some(digest));
                }
                drive.mount(&self.media(), &item.ticket.location.volume)?;
                let bytes = drive.read(&item.ticket)?;
                let part = range.slice(&bytes);
                let (_, digest) = self.stage_range_bytes(
                    &item.id,
                    &item.destination,
                    &item.ticket,
                    range,
                    part,
                    fault,
                )?;
                Ok(Some(digest))
            }
            None => {
                if self
                    .staged(&item.id, &item.destination, &item.ticket)?
                    .is_some()
                {
                    return Ok(None);
                }
                drive.mount(&self.media(), &item.ticket.location.volume)?;
                let bytes = drive.read(&item.ticket)?;
                self.stage_bytes(&item.id, &item.destination, &item.ticket, &bytes, fault)?;
                Ok(None)
            }
        }
    }

    pub fn deliver(&self, id: &Id, fault: Fault) -> Result<Delivered> {
        let mut queue = self.load_queue()?;
        let item = queue.get_mut(id)?;
        if item.state == State::Delivered {
            return if item.is_range() {
                let published = self.range_delivery_receipt(id)?;
                Ok(Delivered {
                    request: published.request,
                    destination: published.destination,
                    ticket: published.result,
                })
            } else {
                self.delivery_receipt(id)
            };
        }
        match item.state {
            State::Staged => {}
            _ => {
                return Err(Error::Conflict(format!(
                    "request {id} cannot deliver from {}",
                    item.state
                )));
            }
        }
        let receipt = if item.is_range() {
            let range = item.range.expect("range request carries its interval");
            let published = self.publish_range_delivery(
                &item.id,
                &item.destination,
                &item.ticket,
                range,
                fault,
            )?;
            Delivered {
                request: published.request,
                destination: published.destination,
                ticket: published.result,
            }
        } else {
            self.publish_delivery(&item.id, &item.destination, &item.ticket, fault)?
        };
        item.state = State::Delivered;
        self.save_queue(&queue)?;
        Ok(receipt)
    }

    /// Full delivery receipt, including the separate source and interval digests for ranges.
    pub fn range_receipt(&self, id: &Id) -> Result<crate::staging::RangeDelivered> {
        let item = self.request(id)?;
        if !item.is_range() {
            return Err(Error::Conflict(format!(
                "request {id} is a whole-object request"
            )));
        }
        self.range_delivery_receipt(id)
    }

    pub fn audit_range(&self, id: &Id) -> Result<crate::staging::RangeDelivered> {
        let item = self.request(id)?;
        if !item.is_range() {
            return Err(Error::Conflict(format!(
                "request {id} is a whole-object request"
            )));
        }
        self.audit_range_delivery(id)
    }

    pub fn retry(&self, id: &Id) -> Result<Request> {
        let mut queue = self.load_queue()?;
        let item = queue.get_mut(id)?;
        match item.state {
            State::Pending => return Ok(item.clone()),
            State::Failed(_) => item.state = State::Pending,
            _ => {
                return Err(Error::Conflict(format!(
                    "request {id} cannot be retried from {}",
                    item.state
                )));
            }
        }
        let result = item.clone();
        self.save_queue(&queue)?;
        Ok(result)
    }

    pub fn cancel(&self, id: &Id) -> Result<Request> {
        let mut queue = self.load_queue()?;
        let item = queue.get_mut(id)?;
        if item.state == State::Cancelled {
            return Ok(item.clone());
        }
        let publishing = if item.is_range() {
            self.has_range_delivery_intent(&item.id, &item.destination)?
        } else {
            self.has_delivery_intent(&item.id, &item.destination)?
        };
        if item.state == State::Delivered || publishing {
            return Err(Error::Conflict(format!(
                "request {id} already began publishing"
            )));
        }
        item.state = State::Cancelled;
        let result = item.clone();
        self.save_queue(&queue)?;
        Ok(result)
    }

    pub fn reclaim(&self, id: &Id) -> Result<u64> {
        let item = self.request(id)?;
        if !item.state.is_terminal() {
            return Err(Error::Conflict(format!(
                "request {id} must be delivered or cancelled before reclaim"
            )));
        }
        if item.is_range() {
            self.clear_staged_range(&item.id, &item.destination)
        } else {
            self.clear_staged(&item.id, &item.destination)
        }
    }

    fn load_queue(&self) -> Result<queue::Queue> {
        queue::load(&self.state("retrieve/requests.v1"))
    }

    fn save_queue(&self, queue: &queue::Queue) -> Result<()> {
        queue::save(&self.state("retrieve/requests.v1"), queue)
    }
}
