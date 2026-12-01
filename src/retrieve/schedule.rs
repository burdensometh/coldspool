use super::{Request, State};
use crate::{Id, Tier};
use std::collections::{BTreeMap, BTreeSet};

pub fn schedule(requests: &[Request]) -> Vec<&Request> {
    let mut grouped: BTreeMap<(Tier, &Id), Vec<&Request>> = BTreeMap::new();
    for item in requests.iter().filter(|item| item.state == State::Pending) {
        let group = (item.tier, &item.ticket.location.volume);
        grouped.entry(group).or_default().push(item);
    }
    let mut groups: Vec<_> = grouped
        .into_iter()
        .map(|((tier, _), members)| {
            let first = members
                .iter()
                .map(|member| member.sequence)
                .min()
                .expect("nonempty volume group");
            ((tier, first), members)
        })
        .collect();
    groups.sort_by_key(|(priority, _)| *priority);
    let mut work = Vec::new();
    for (_, mut members) in groups {
        members.sort_by_key(|item| (item.ticket.location.offset, item.sequence));
        work.extend(members);
    }
    work
}

/// Order the pending members of a frozen round on one volume.
///
/// Only identifiers in `members` participate; later arrivals are excluded even
/// when they share the volume. Members are ordered by their media offset and
/// then their queue sequence, matching the per-volume read order of `schedule`.
pub(super) fn order_round<'a>(
    requests: &'a [Request],
    volume: &Id,
    members: &BTreeSet<Id>,
) -> Vec<&'a Request> {
    let mut work: Vec<&Request> = requests
        .iter()
        .filter(|item| {
            item.state == State::Pending
                && item.ticket.location.volume == *volume
                && members.contains(&item.id)
        })
        .collect();
    work.sort_by_key(|item| (item.ticket.location.offset, item.sequence));
    work
}
