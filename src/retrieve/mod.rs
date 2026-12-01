mod queue;
mod round;
mod schedule;

use crate::{
    Error, Fault, Id, Result, Spool, Tier,
    staging::Delivered,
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

/// A frozen window of pending requests that share one volume.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Round {
    /// Monotonic round number, assigned when the round is first scoped.
    pub sequence: u64,
    /// The single volume every member is pinned to.
    pub volume: Id,
    /// Member request identifiers in read order, fixed when the round opened.
    pub members: Vec<Id>,
}

/// Result of one budgeted retrieval execution.
#[derive(Clone, Debug, Default)]
pub struct BudgetBatch {
    /// The round this execution worked on, if any pending request was eligible.
    pub round: Option<Round>,
    /// Head-movement budget granted for this execution.
    pub budget: u64,
    /// Head movement actually spent on the round volume, from seek events.
    pub spent: u64,
    /// `budget - spent`, recomputable from the emitted seek trace.
    pub remaining: u64,
    /// Members processed by this execution, in order.
    pub results: Vec<Work>,
    /// Pending members left for a later execution, starting with the first
    /// request whose seek would have exceeded the budget.
    pub deferred: Vec<Id>,
    pub trace: Trace,
}

impl BudgetBatch {
    pub fn failed(&self) -> usize {
        self.results
            .iter()
            .filter(|work| matches!(work.state, State::Failed(_)))
            .count()
    }
}

/// One pending member of a prospective or resumed round, as the next budgeted
/// execution would treat it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedWork {
    pub request: Id,
    pub offset: u64,
    /// Predicted head movement from the position left by earlier members.
    pub cost: u64,
    /// Whether this member fits within the plan budget.
    pub taken: bool,
    /// Whether the payload is already staged, so it costs no movement.
    pub staged: bool,
}

/// A dry-run of one budgeted execution; nothing is persisted.
#[derive(Clone, Debug)]
pub struct RoundPlan {
    pub round: Option<Round>,
    /// True when the plan continues an already-scoped round.
    pub resuming: bool,
    pub budget: u64,
    /// Predicted head movement of the members marked `taken`.
    pub spent: u64,
    pub remaining: u64,
    pub items: Vec<PlannedWork>,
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

    /// Stage the same-volume round within a head-movement budget.
    ///
    /// The first call scopes a fresh round from the pending requests that share
    /// the next scheduled volume, freezing its membership. A later call resumes
    /// the open round with whatever budget it is given; requests enqueued after
    /// the round opened stay out of it. Each execution mounts once, so the head
    /// starts at zero, and only movement on the round's volume counts. A member
    /// is taken when the movement already spent plus its seek is at most the
    /// budget; a zero-distance read costs nothing. The first member that would
    /// exceed the budget, and every member after it, is deferred untouched and
    /// keeps its pending state and attempt count.
    pub fn stage_round(&self, budget: u64, fault: Fault) -> Result<BudgetBatch> {
        if budget == 0 {
            return Err(Error::Invalid("retrieval budget must be positive".into()));
        }
        let mut queue = self.load_queue()?;
        let mut state = self.load_round()?;
        let round = match self.resolve_round(&queue, &mut state, true)? {
            Some(round) => round,
            None => return Ok(BudgetBatch::default()),
        };
        let members: std::collections::BTreeSet<Id> = round.members.iter().cloned().collect();
        let work: Vec<(Id, ReadTicket)> =
            schedule::order_round(&queue.entries, &round.volume, &members)
                .into_iter()
                .map(|item| (item.id.clone(), item.ticket.clone()))
                .collect();
        if work.is_empty() {
            // Every member already left the pending state; the round is done.
            self.close_round(&mut state)?;
            return Ok(BudgetBatch::default());
        }

        let mut drive = Drive::new(self.config().drive.clone());
        let mut batch = BudgetBatch {
            budget,
            round: Some(round.clone()),
            ..BudgetBatch::default()
        };
        let mut deferred = false;
        for (id, ticket) in work {
            if deferred {
                batch.deferred.push(id);
                continue;
            }
            let current = queue.get_mut(&id)?;
            let staged = self.staged(&current.id, &current.destination, &current.ticket)?;
            let cost = match &staged {
                Some(_) => 0,
                None => predicted_cost(&drive, &round.volume, &ticket),
            };
            let spent = drive.trace().seek_bytes_on(&round.volume);
            if spent + cost > budget {
                deferred = true;
                batch.deferred.push(id);
                continue;
            }
            let outcome = self.stage_one(&current, &mut drive, fault);
            current.state = match outcome {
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
        batch.spent = drive.trace().seek_bytes_on(&round.volume);
        batch.remaining = budget - batch.spent;
        batch.trace = drive.into_trace();

        // A round with no pending members left has been fully consumed.
        if round_is_exhausted(
            &queue,
            &round::Round {
                sequence: round.sequence,
                volume: round.volume.clone(),
                members: round.members.clone(),
            },
        ) {
            self.close_round(&mut state)?;
        }
        Ok(batch)
    }

    /// Predict one budgeted execution without changing any state.
    pub fn plan_round(&self, budget: u64) -> Result<RoundPlan> {
        if budget == 0 {
            return Err(Error::Invalid("retrieval budget must be positive".into()));
        }
        let queue = self.load_queue()?;
        let mut state = self.load_round()?;
        let round = match self.resolve_round(&queue, &mut state, false)? {
            Some(round) => round,
            None => {
                return Ok(RoundPlan {
                    round: None,
                    resuming: false,
                    budget,
                    spent: 0,
                    remaining: budget,
                    items: Vec::new(),
                });
            }
        };
        let resuming = state
            .active
            .as_ref()
            .is_some_and(|active| active.sequence == round.sequence);
        let members: std::collections::BTreeSet<Id> = round.members.iter().cloned().collect();
        let work = schedule::order_round(&queue.entries, &round.volume, &members);
        if work.is_empty() {
            return Ok(RoundPlan {
                round: None,
                resuming: false,
                budget,
                spent: 0,
                remaining: budget,
                items: Vec::new(),
            });
        }
        // Model the head offline because planning must not touch the media.
        let mut cursor = 0u64;
        let mut spent = 0u64;
        let mut full = false;
        let mut items = Vec::new();
        for item in work {
            let staged = self
                .staged(&item.id, &item.destination, &item.ticket)?
                .is_some();
            let target = item.ticket.location.offset;
            let cost = if staged { 0 } else { cursor.abs_diff(target) };
            let taken = !full && spent + cost <= budget;
            if taken {
                spent += cost;
                // Only a real read advances the head; a staged member reads
                // nothing, so the next seek still starts from the same place.
                if !staged {
                    cursor = item.ticket.location.end;
                }
            } else {
                full = true;
            }
            items.push(PlannedWork {
                request: item.id.clone(),
                offset: target,
                cost,
                taken,
                staged,
            });
        }
        Ok(RoundPlan {
            round: Some(round),
            resuming,
            budget,
            spent,
            remaining: budget - spent,
            items,
        })
    }

    /// Resolve the round to work on, scoping a fresh one from the next
    /// scheduled volume when none is open. Newly scoped membership is persisted
    /// only when `persist` is set; planning inspects without committing a round.
    fn resolve_round(
        &self,
        queue: &queue::Queue,
        state: &mut round::State,
        persist: bool,
    ) -> Result<Option<Round>> {
        if persist {
            self.prune_exhausted_round(queue, state)?;
        }
        if let Some(active) = &state.active {
            // While planning, a spent round yields to the next window instead
            // of reporting an empty resume.
            if persist || !round_is_exhausted(queue, active) {
                return Ok(Some(Round {
                    sequence: active.sequence,
                    volume: active.volume.clone(),
                    members: active.members.clone(),
                }));
            }
        }
        let ordered = schedule(&queue.entries);
        let Some(leader) = ordered.first() else {
            return Ok(None);
        };
        let volume = leader.ticket.location.volume.clone();
        let mut members = Vec::new();
        for item in &ordered {
            if item.ticket.location.volume == volume {
                members.push(item.id.clone());
            }
        }
        let sequence = state.next;
        let next = sequence
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("retrieve round sequence exhausted".into()))?;
        let round = Round {
            sequence,
            volume,
            members,
        };
        if persist {
            state.next = next;
            state.active = Some(round::Round {
                sequence: round.sequence,
                volume: round.volume.clone(),
                members: round.members.clone(),
            });
            self.save_round(state)?;
        }
        Ok(Some(round))
    }

    fn close_round(&self, state: &mut round::State) -> Result<()> {
        if state.active.take().is_some() {
            self.save_round(state)?;
        }
        Ok(())
    }

    /// Finish an open round whose members are all no longer pending, so the
    /// next call scopes a fresh window instead of resuming a spent one.
    fn prune_exhausted_round(&self, queue: &queue::Queue, state: &mut round::State) -> Result<()> {
        let exhausted = state
            .active
            .as_ref()
            .is_some_and(|active| round_is_exhausted(queue, active));
        if exhausted {
            self.close_round(state)?;
        }
        Ok(())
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

    fn load_round(&self) -> Result<round::State> {
        round::load(&self.state("retrieve/round.v1"))
    }

    fn save_round(&self, state: &round::State) -> Result<()> {
        round::save(&self.state("retrieve/round.v1"), state)
    }
}

/// Movement the next `read` of `ticket` would add to the head on `volume`.
///
/// A ticket already staged adds none. Otherwise the read seeks from the current
/// head position, or from the volume start when the drive has yet to mount.
fn predicted_cost(drive: &Drive, volume: &Id, ticket: &ReadTicket) -> u64 {
    drive
        .head_position(volume)
        .unwrap_or(0)
        .abs_diff(ticket.location.offset)
}

/// Whether none of a round's frozen members remain pending.
fn round_is_exhausted(queue: &queue::Queue, active: &round::Round) -> bool {
    !queue
        .entries
        .iter()
        .any(|item| item.state == State::Pending && active.members.iter().any(|id| id == &item.id))
}
