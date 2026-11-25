use crate::Tier;
use std::fmt;

const DAY: u64 = 86_400;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retention {
    pub archived_at: u64,
    pub until: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionState {
    BeforeArchive,
    Retained,
    PastDeadline,
}

impl fmt::Display for RetentionState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BeforeArchive => "before-archive",
            Self::Retained => "retained",
            Self::PastDeadline => "past-deadline",
        })
    }
}

impl Retention {
    pub fn v1(tier: Tier, archived_at: u64) -> Self {
        let days = match tier {
            Tier::Rush => 30,
            Tier::Standard => 90,
            Tier::Bulk => 365,
        };
        Self {
            archived_at,
            until: archived_at.saturating_add(days * DAY),
        }
    }

    pub fn state_at(self, epoch: u64) -> RetentionState {
        if epoch < self.archived_at {
            RetentionState::BeforeArchive
        } else if epoch < self.until {
            RetentionState::Retained
        } else {
            RetentionState::PastDeadline
        }
    }
}
