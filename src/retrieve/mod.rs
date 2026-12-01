mod queue;
mod schedule;

use crate::{
    Error, Fault, Id, Result, Spool, Tier,
    staging::{Delivered, StageHealth},
    volume::{Drive, ReadTicket, Trace},
};
use std::fmt;

pub use schedule::schedule;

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
    pub ticket: ReadTicket,
    pub state: State,
    pub attempts: u64,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Restoration {
    /// Held staging verifies against the pinned ticket; nothing was read.
    Intact,
    /// The payload verified but its receipt was gone and was republished.
    ReceiptRestored,
    /// The payload was missing or corrupt and was re-read from archive media.
    Restaged,
    /// Recovery of this request did not complete.
    Failed(String),
}

impl fmt::Display for Restoration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Intact => "intact",
            Self::ReceiptRestored => "receipt-restored",
            Self::Restaged => "restaged",
            Self::Failed(_) => "failed",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recovered {
    pub request: Id,
    pub outcome: Restoration,
}

#[derive(Clone, Debug, Default)]
pub struct Recovery {
    pub results: Vec<Recovered>,
    pub trace: Trace,
}

impl Recovery {
    pub fn failed(&self) -> usize {
        self.results
            .iter()
            .filter(|item| matches!(item.outcome, Restoration::Failed(_)))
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
        let mut queue = self.load_queue()?;
        if let Some(current) = queue.find(id) {
            if current.ticket.asset.key != *key
                || current.destination != *destination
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
                Ok(()) => State::Staged,
                Err(error @ Error::Interrupted(_)) => return Err(error),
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

    fn stage_one(&self, item: &Request, drive: &mut Drive, fault: Fault) -> Result<()> {
        if self
            .staged(&item.id, &item.destination, &item.ticket)?
            .is_some()
        {
            return Ok(());
        }
        drive.mount(&self.media(), &item.ticket.location.volume)?;
        let bytes = drive.read(&item.ticket)?;
        self.stage_bytes(&item.id, &item.destination, &item.ticket, &bytes, fault)?;
        Ok(())
    }

    /// Restore staging for requests that are staged but not yet delivered when
    /// the staging disk lost or corrupted their files. Each candidate is
    /// checked against its pinned ticket: intact staging is left alone without
    /// mounting a volume, a lost receipt is republished without a media read,
    /// and only a missing or corrupt payload is re-read from the request's
    /// original generation, volume and extent. Requests with a durable
    /// delivery receipt are complete and are never re-read.
    pub fn recover_staging(&self, fault: Fault) -> Result<Recovery> {
        let mut queue = self.load_queue()?;
        let mut candidates = Vec::new();
        for item in &queue.entries {
            if item.state != State::Staged {
                continue;
            }
            if self.has_delivery_receipt(&item.id, &item.destination)? {
                continue;
            }
            candidates.push(item.clone());
        }
        candidates.sort_by(|left, right| {
            (
                &left.ticket.location.volume,
                left.ticket.location.offset,
                left.sequence,
            )
                .cmp(&(
                    &right.ticket.location.volume,
                    right.ticket.location.offset,
                    right.sequence,
                ))
        });
        let mut drive = Drive::new(self.config().drive.clone());
        let mut recovery = Recovery::default();
        for item in &candidates {
            let health = match self.stage_health(&item.id, &item.destination, &item.ticket) {
                Ok(health) => health,
                Err(error) => {
                    recovery.results.push(Recovered {
                        request: item.id.clone(),
                        outcome: Restoration::Failed(error.to_string()),
                    });
                    continue;
                }
            };
            let restaged = match health {
                StageHealth::Intact => {
                    recovery.results.push(Recovered {
                        request: item.id.clone(),
                        outcome: Restoration::Intact,
                    });
                    continue;
                }
                StageHealth::ReceiptMissing => {
                    self.republish_stage(&item.id, &item.destination, &item.ticket)?;
                    recovery.results.push(Recovered {
                        request: item.id.clone(),
                        outcome: Restoration::ReceiptRestored,
                    });
                    continue;
                }
                StageHealth::PayloadLost => self.restage_one(item, &mut drive, fault),
            };
            let outcome = match restaged {
                Ok(()) => Restoration::Restaged,
                Err(error @ Error::Interrupted(_)) => return Err(error),
                Err(error) => Restoration::Failed(error.to_string()),
            };
            let current = queue.get_mut(&item.id)?;
            current.attempts = current.attempts.checked_add(1).ok_or_else(|| {
                Error::Conflict(format!("attempt count exhausted for {}", current.id))
            })?;
            self.save_queue(&queue)?;
            recovery.results.push(Recovered {
                request: item.id.clone(),
                outcome,
            });
        }
        drive.unmount();
        recovery.trace = drive.into_trace();
        Ok(recovery)
    }

    fn restage_one(&self, item: &Request, drive: &mut Drive, fault: Fault) -> Result<()> {
        self.clear_stage_receipt(&item.id, &item.destination)?;
        drive.mount(&self.media(), &item.ticket.location.volume)?;
        let bytes = drive.read(&item.ticket)?;
        self.stage_bytes(&item.id, &item.destination, &item.ticket, &bytes, fault)?;
        Ok(())
    }

    pub fn deliver(&self, id: &Id, fault: Fault) -> Result<Delivered> {
        let mut queue = self.load_queue()?;
        let item = queue.get_mut(id)?;
        match item.state {
            State::Delivered => return self.delivery_receipt(id),
            State::Staged => {}
            _ => {
                return Err(Error::Conflict(format!(
                    "request {id} cannot deliver from {}",
                    item.state
                )));
            }
        }
        let receipt = self.publish_delivery(&item.id, &item.destination, &item.ticket, fault)?;
        item.state = State::Delivered;
        self.save_queue(&queue)?;
        Ok(receipt)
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
        if item.state == State::Delivered
            || self.has_delivery_intent(&item.id, &item.destination)?
        {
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
        self.clear_staged(&item.id, &item.destination)
    }

    fn load_queue(&self) -> Result<queue::Queue> {
        queue::load(&self.state("retrieve/requests.v1"))
    }

    fn save_queue(&self, queue: &queue::Queue) -> Result<()> {
        queue::save(&self.state("retrieve/requests.v1"), queue)
    }
}
