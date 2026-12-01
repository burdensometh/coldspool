use crate::{Error, Id, Result, Tier, wire};
use std::{
    fmt,
    fmt::Write,
    path::{Path, PathBuf},
};

const DAY: u64 = 86_400;

/// Identifier of the retention policy baked into the original v1 catalog rules:
/// 30, 90 and 365 days for rush, standard and bulk tiers.
pub const V1_POLICY: &str = "v1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retention {
    pub policy: Id,
    pub retain_days: u64,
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
    pub fn new(policy: Id, retain_days: u64, archived_at: u64) -> Self {
        Self {
            policy,
            retain_days,
            archived_at,
            until: archived_at.saturating_add(retain_days.saturating_mul(DAY)),
        }
    }

    /// Deadline under the original v1 rule: tier duration counted from the
    /// archive timestamp. Retained for explaining entries written before
    /// policy versioning existed.
    pub fn v1(tier: Tier, archived_at: u64) -> Self {
        Self::new(
            Id::new(V1_POLICY).expect("v1 is a valid identifier"),
            PolicyRegistry::v1_duration(tier),
            archived_at,
        )
    }

    pub fn state_at(&self, epoch: u64) -> RetentionState {
        if epoch < self.archived_at {
            RetentionState::BeforeArchive
        } else if epoch < self.until {
            RetentionState::Retained
        } else {
            RetentionState::PastDeadline
        }
    }
}

const HEADER: &str = "COLD-SPOOL-POLICIES-V1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetentionPolicy {
    pub id: Id,
    pub active: bool,
    pub rush_days: u64,
    pub standard_days: u64,
    pub bulk_days: u64,
}

impl RetentionPolicy {
    pub fn v1() -> Self {
        Self {
            id: Id::new(V1_POLICY).expect("v1 is a valid identifier"),
            active: true,
            rush_days: 30,
            standard_days: 90,
            bulk_days: 365,
        }
    }

    pub fn duration_days(&self, tier: Tier) -> u64 {
        match tier {
            Tier::Rush => self.rush_days,
            Tier::Standard => self.standard_days,
            Tier::Bulk => self.bulk_days,
        }
    }

    fn validate(&self) -> Result<()> {
        for (label, days) in [
            ("rush", self.rush_days),
            ("standard", self.standard_days),
            ("bulk", self.bulk_days),
        ] {
            if days == 0 || days > MAX_DAYS {
                return Err(Error::Invalid(format!(
                    "{label} retention must be 1..={MAX_DAYS} days"
                )));
            }
        }
        Ok(())
    }
}

/// Upper bound for a tier retention window, roughly 1000 years. Keeps every
/// derived deadline inside `u64` seconds regardless of the archive epoch.
pub const MAX_DAYS: u64 = 365_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyRegistry {
    policies: Vec<RetentionPolicy>,
}

impl Default for PolicyRegistry {
    fn default() -> Self {
        Self {
            policies: vec![RetentionPolicy::v1()],
        }
    }
}

impl PolicyRegistry {
    pub fn policies(&self) -> &[RetentionPolicy] {
        &self.policies
    }

    pub fn get(&self, id: &Id) -> Result<&RetentionPolicy> {
        self.policies
            .iter()
            .find(|policy| policy.id == *id)
            .ok_or_else(|| Error::Missing(format!("retention policy {id}")))
    }

    pub fn active(&self) -> &RetentionPolicy {
        self.policies
            .iter()
            .find(|policy| policy.active)
            .expect("a registry always has an active policy")
    }

    pub fn active_id(&self) -> Id {
        self.active().id.clone()
    }

    /// Register a new policy version and make it active. Existing policies,
    /// including the entries already stamped with them, are never modified.
    pub fn activate(&mut self, policy: RetentionPolicy) -> Result<()> {
        policy.validate()?;
        if self
            .policies
            .iter()
            .any(|existing| existing.id == policy.id)
        {
            return Err(Error::Conflict(format!(
                "retention policy {} already exists",
                policy.id
            )));
        }
        for existing in &mut self.policies {
            existing.active = false;
        }
        let mut policy = policy;
        policy.active = true;
        self.policies.push(policy);
        Ok(())
    }

    /// Durations that the original v1 rule assigned to a tier. Used when
    /// explaining the provenance of entries written before policy versioning.
    pub fn v1_duration(tier: Tier) -> u64 {
        RetentionPolicy::v1().duration_days(tier)
    }
}

pub(crate) struct PolicyStore {
    path: PathBuf,
}

impl PolicyStore {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub(crate) fn path_ref(&self) -> &Path {
        &self.path
    }

    /// Load the registry. An archive created before policy versioning has no
    /// registry file; such an archive still contains exactly the built-in v1
    /// policy, which is active.
    pub(crate) fn load(&self) -> Result<PolicyRegistry> {
        let rows = match wire::rows(&self.path, HEADER) {
            Ok(rows) => rows,
            Err(error) if error.is_missing_file() => return Ok(PolicyRegistry::default()),
            Err(error) => return Err(error),
        };
        let mut policies = Vec::new();
        let mut active_count = 0;
        for row in rows {
            let [id, active, rush, standard, bulk] = wire::fields(&row)?;
            let active = match active {
                "active" => true,
                "inactive" => false,
                _ => {
                    return Err(Error::Corrupt(format!(
                        "policy {id} has unknown active marker {active:?}"
                    )));
                }
            };
            if active {
                active_count += 1;
            }
            let policy = RetentionPolicy {
                id: wire::parsed(id, "retention policy id")?,
                active,
                rush_days: wire::number(rush, "rush retention days")?,
                standard_days: wire::number(standard, "standard retention days")?,
                bulk_days: wire::number(bulk, "bulk retention days")?,
            };
            policy
                .validate()
                .map_err(|error| Error::Corrupt(error.to_string()))?;
            policies.push(policy);
        }
        if policies.is_empty() {
            return Err(Error::Corrupt("retention policy registry is empty".into()));
        }
        if active_count != 1 {
            return Err(Error::Corrupt(format!(
                "retention policy registry must have exactly one active policy, found {active_count}"
            )));
        }
        let mut seen = std::collections::BTreeSet::new();
        if !policies.iter().all(|policy| seen.insert(policy.id.clone())) {
            return Err(Error::Corrupt(
                "retention policy registry has duplicate versions".into(),
            ));
        }
        Ok(PolicyRegistry { policies })
    }

    pub(crate) fn save(&self, registry: &PolicyRegistry) -> Result<()> {
        let mut body = String::new();
        for policy in &registry.policies {
            writeln!(
                body,
                "{}\t{}\t{}\t{}\t{}",
                policy.id,
                if policy.active { "active" } else { "inactive" },
                policy.rush_days,
                policy.standard_days,
                policy.bulk_days,
            )
            .expect("string write");
        }
        wire::store(&self.path, HEADER, &body)
    }
}

/// Position of a resumable backfill inside the catalog's ordered entries.
/// `last_asset` is the next entry to examine: the cursor is persisted before
/// each entry is touched, and replaying an already-stamped entry is a no-op.
/// A missing journal file means no backfill has started or the previous run
/// reached the end; finishing removes the file so later reruns are cheap
/// no-ops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillCursor {
    pub last_asset: crate::Asset,
    pub stamped: u64,
    pub scanned: u64,
}

const BACKFILL_HEADER: &str = "COLD-SPOOL-BACKFILL-V1";

/// Resumable cursor for the retention backfill, persisted at
/// `catalog/backfill.v1` while a run is in progress.
pub struct BackfillJournal {
    path: PathBuf,
}

impl BackfillJournal {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn load(&self) -> Result<Option<BackfillCursor>> {
        let rows = match wire::rows(&self.path, BACKFILL_HEADER) {
            Ok(rows) => rows,
            Err(error) if error.is_missing_file() => return Ok(None),
            Err(error) => return Err(error),
        };
        let [key, generation, stamped, scanned] = if rows.len() == 1 {
            wire::fields(&rows[0])?
        } else {
            return Err(Error::Corrupt(
                "retention backfill journal must contain one row".into(),
            ));
        };
        let asset = crate::Asset::new(
            wire::parsed(key, "backfill cursor key")?,
            wire::number(generation, "backfill cursor generation")?,
        )
        .map_err(|error| Error::Corrupt(error.to_string()))?;
        Ok(Some(BackfillCursor {
            last_asset: asset,
            stamped: wire::number(stamped, "backfill stamped count")?,
            scanned: wire::number(scanned, "backfill scanned count")?,
        }))
    }

    pub(crate) fn save(&self, cursor: &BackfillCursor) -> Result<()> {
        wire::store(
            &self.path,
            BACKFILL_HEADER,
            &format!(
                "{}\t{}\t{}\t{}\n",
                cursor.last_asset.key, cursor.last_asset.generation, cursor.stamped, cursor.scanned,
            ),
        )
    }

    pub(crate) fn clear(&self) -> Result<()> {
        crate::fs::remove_if_exists(&self.path)?;
        Ok(())
    }
}
