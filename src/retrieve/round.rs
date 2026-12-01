use crate::{Error, Id, Result, wire};
use std::{collections::BTreeSet, fmt::Write, path::Path};

const HEADER: &str = "COLD-SPOOL-RETRIEVE-ROUND-V1";

/// A frozen, single-volume window of pending requests.
///
/// Membership is fixed when the round opens. Requests enqueued afterwards are
/// excluded until the round finishes and the next window is scoped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Round {
    pub(super) sequence: u64,
    pub(super) volume: Id,
    pub(super) members: Vec<Id>,
}

/// Durable round bookkeeping.
///
/// `next` is the sequence a newly scoped round will receive, so numbering
/// survives a completed round being closed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct State {
    pub(super) next: u64,
    pub(super) active: Option<Round>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            next: 1,
            active: None,
        }
    }
}

pub(super) fn load(path: &Path) -> Result<State> {
    let rows = match wire::rows(path, HEADER) {
        Ok(rows) => rows,
        Err(error) if error.is_missing_file() => return Ok(State::default()),
        Err(error) => return Err(error),
    };
    let mut counter = None;
    let mut active_sequence = None;
    let mut active_volume = None;
    let mut members = Vec::new();
    let mut seen = BTreeSet::new();
    for row in rows {
        let mut fields = row.split('\t');
        match fields.next() {
            Some("N") => {
                let sequence = fields
                    .next()
                    .ok_or_else(|| Error::Corrupt("retrieve round counter is empty".into()))?;
                if fields.next().is_some() || counter.is_some() {
                    return Err(Error::Corrupt(
                        "retrieve round counter row is malformed".into(),
                    ));
                }
                counter = Some(wire::number(sequence, "retrieve round counter")?);
            }
            Some("R") => {
                let sequence = fields
                    .next()
                    .ok_or_else(|| Error::Corrupt("retrieve round header is empty".into()))?;
                let volume = fields
                    .next()
                    .ok_or_else(|| Error::Corrupt("retrieve round volume is empty".into()))?;
                if fields.next().is_some() || active_sequence.is_some() || !members.is_empty() {
                    return Err(Error::Corrupt(
                        "retrieve round header row is malformed".into(),
                    ));
                }
                active_sequence = Some(wire::number(sequence, "retrieve round sequence")?);
                active_volume = Some(wire::parsed(volume, "retrieve round volume")?);
            }
            Some("M") => {
                let member = fields
                    .next()
                    .ok_or_else(|| Error::Corrupt("retrieve round member is empty".into()))?;
                if fields.next().is_some() {
                    return Err(Error::Corrupt(
                        "retrieve round member row is malformed".into(),
                    ));
                }
                if active_sequence.is_none() {
                    return Err(Error::Corrupt(
                        "retrieve round member precedes its header".into(),
                    ));
                }
                let member: Id = wire::parsed(member, "retrieve round member")?;
                if !seen.insert(member.clone()) {
                    return Err(Error::Corrupt(format!(
                        "retrieve round repeats member {member}"
                    )));
                }
                members.push(member);
            }
            _ => return Err(Error::Corrupt("unknown retrieve round row".into())),
        }
    }
    let next =
        counter.ok_or_else(|| Error::Corrupt("retrieve round file has no counter row".into()))?;
    if next == 0 {
        return Err(Error::Corrupt("retrieve round counter is zero".into()));
    }
    let active = match (active_sequence, active_volume) {
        (Some(sequence), Some(volume)) => {
            if sequence == 0 || sequence >= next {
                return Err(Error::Corrupt(
                    "retrieve round sequence is outside the counter".into(),
                ));
            }
            if members.is_empty() {
                return Err(Error::Corrupt("retrieve round has no members".into()));
            }
            Some(Round {
                sequence,
                volume,
                members,
            })
        }
        (None, None) => None,
        _ => {
            return Err(Error::Corrupt("retrieve round header is incomplete".into()));
        }
    };
    Ok(State { next, active })
}

pub(super) fn save(path: &Path, state: &State) -> Result<()> {
    let mut body = String::new();
    writeln!(body, "N\t{}", state.next).expect("string write");
    if let Some(round) = &state.active {
        writeln!(body, "R\t{}\t{}", round.sequence, round.volume).expect("string write");
        for member in &round.members {
            writeln!(body, "M\t{member}").expect("string write");
        }
    }
    wire::store(path, HEADER, &body)
}
