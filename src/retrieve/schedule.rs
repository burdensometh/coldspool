use super::{Request, State};
use crate::Id;
use std::collections::BTreeMap;

/// Pending requests in the legacy single-loader order: tier priority, then the
/// volume holding the earliest queued member, with each volume's reads sorted by
/// media offset. A one-loader fleet reproduces this ordering exactly.
pub fn schedule(requests: &[Request]) -> Vec<&Request> {
    groups(requests)
        .into_iter()
        .flat_map(|(_, members)| members)
        .collect()
}

/// Partition pending work across independent loading devices. Volume groups stay
/// whole so one loader owns each volume's head position and seeks for the batch;
/// the groups are handed to loaders round-robin in their scheduled priority order.
/// Each returned lane preserves the within-volume offset ordering.
pub fn fleet_schedule<'a>(requests: &'a [Request], loaders: &[Id]) -> Vec<(Id, Vec<&'a Request>)> {
    debug_assert!(!loaders.is_empty(), "fleet always has at least one loader");
    let mut lanes: Vec<(Id, Vec<&'a Request>)> = loaders
        .iter()
        .map(|loader| (loader.clone(), Vec::new()))
        .collect();
    for (index, (_, members)) in groups(requests).into_iter().enumerate() {
        let lane = &mut lanes[index % loaders.len()].1;
        lane.extend(members);
    }
    lanes
}

fn groups<'a>(requests: &'a [Request]) -> Vec<((crate::Tier, u64), Vec<&'a Request>)> {
    let mut grouped: BTreeMap<(crate::Tier, &Id), Vec<&Request>> = BTreeMap::new();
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
    for (_, members) in &mut groups {
        members.sort_by_key(|item| (item.ticket.location.offset, item.sequence));
    }
    groups
}
