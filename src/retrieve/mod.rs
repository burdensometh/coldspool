mod loaders;
mod queue;
mod schedule;

use crate::{
    Error, Fault, Id, Result, Spool, Tier,
    staging::Delivered,
    volume::{DriveSet, ReadTicket, Trace},
};
use std::fmt;

pub use loaders::LoaderFleet;
pub use schedule::{fleet_schedule, schedule};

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

    /// The work lanes a `retrieve run` would use: one ordered request list per
    /// loading device. With a single default loader this is the legacy schedule.
    pub fn pending_lanes(&self, limit: usize) -> Result<Vec<(Id, Vec<Request>)>> {
        if limit == 0 {
            return Err(Error::Invalid("run limit must be positive".into()));
        }
        let queue = self.load_queue()?;
        let fleet = self.loaders()?;
        let mut taken = 0usize;
        let mut lanes = Vec::with_capacity(fleet.loaders.len());
        for (loader, members) in fleet_schedule(&queue.entries, &fleet.loaders) {
            let remaining = limit - taken;
            if remaining == 0 {
                lanes.push((loader, Vec::new()));
                continue;
            }
            let lane: Vec<Request> = members.into_iter().take(remaining).cloned().collect();
            taken += lane.len();
            lanes.push((loader, lane));
        }
        Ok(lanes)
    }

    pub fn stage_pending(&self, limit: usize, fault: Fault) -> Result<Batch> {
        let lanes = self.pending_lanes(limit)?;
        let mut queue = self.load_queue()?;
        let media = self.media();
        let mut drives = DriveSet::new(lanes.iter().map(|(loader, _)| loader.clone()));
        let mut batch = Batch::default();
        let mut order: Vec<Id> = Vec::new();
        for (_, work) in &lanes {
            for item in work {
                order.push(item.id.clone());
            }
        }
        for (loader, work) in lanes {
            for item in work {
                let current = queue.get_mut(&item.id)?;
                let staged = self.stage_one(&item, &loader, &mut drives, &media, fault);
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
        }
        batch.results.sort_by_key(|work| {
            order
                .iter()
                .position(|id| id == &work.request)
                .expect("scheduled request")
        });
        batch.trace = Trace::merge(drives.into_traces());
        Ok(batch)
    }

    fn stage_one(
        &self,
        item: &Request,
        loader: &Id,
        drives: &mut DriveSet,
        media: &crate::volume::Media,
        fault: Fault,
    ) -> Result<()> {
        if self
            .staged(&item.id, &item.destination, &item.ticket)?
            .is_some()
        {
            return Ok(());
        }
        let bytes = drives.stage_lane(loader, media, &item.ticket)?;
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
