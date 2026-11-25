use super::{Request, State};
use crate::{Id, Tier};
use std::collections::BTreeMap;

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
