mod persistence;
mod policy;

use crate::{
    Asset, Digest, Error, Fault, Id, Result, Spool, Stop, Tier,
    volume::{Location, ReadTicket, Record, RecordKind},
};
pub(crate) use policy::PolicyStore;
pub use policy::{
    BackfillCursor, BackfillJournal, PolicyRegistry, Retention, RetentionPolicy, RetentionState,
    V1_POLICY,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    pub location: Location,
    pub operation: Id,
}

#[derive(Clone, Debug)]
pub struct Entry {
    pub asset: Asset,
    pub tier: Tier,
    pub digest: Digest,
    pub length: u64,
    pub archived_at: u64,
    /// Retention policy version that explains this entry's deadline. Entries
    /// written before policy versioning carry the built-in `v1` policy.
    pub policy: Id,
    /// Tier duration in days under `policy` at the time the entry was sealed.
    pub retain_days: u64,
    /// Whether the catalog row explicitly recorded `policy` and
    /// `retain_days`. Legacy ten-field rows load as false until the retention
    /// backfill stamps them; the field is bookkeeping and is excluded from
    /// equality so stamping does not change entry identity.
    pub policy_stamped: bool,
    pub original: Placement,
    pub moves: Vec<Placement>,
}

impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.asset == other.asset
            && self.tier == other.tier
            && self.digest == other.digest
            && self.length == other.length
            && self.archived_at == other.archived_at
            && self.policy == other.policy
            && self.retain_days == other.retain_days
            && self.original == other.original
            && self.moves == other.moves
    }
}

impl Eq for Entry {}

impl Entry {
    pub fn preferred(&self) -> &Placement {
        self.moves.last().unwrap_or(&self.original)
    }

    pub fn ticket(&self) -> ReadTicket {
        ReadTicket {
            asset: self.asset.clone(),
            location: self.preferred().location.clone(),
            length: self.length,
            digest: self.digest,
        }
    }

    pub fn retention(&self) -> Retention {
        Retention::new(self.policy.clone(), self.retain_days, self.archived_at)
    }

    /// Entries persisted by the original v1 catalog have no explicit policy
    /// fields until the retention backfill stamps them.
    pub fn is_legacy_policy(&self) -> bool {
        !self.policy_stamped && self.policy.as_str() == V1_POLICY
    }

    pub fn placements(&self) -> impl Iterator<Item = &Placement> {
        std::iter::once(&self.original).chain(&self.moves)
    }

    pub fn ticket_at(&self, location: &Location) -> Result<ReadTicket> {
        if !self
            .placements()
            .any(|placement| placement.location == *location)
        {
            return Err(Error::Missing(format!(
                "placement {location} of {}",
                self.asset
            )));
        }
        Ok(ReadTicket {
            asset: self.asset.clone(),
            location: location.clone(),
            length: self.length,
            digest: self.digest,
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    entries: BTreeMap<Asset, Entry>,
}

impl Catalog {
    /// Tier duration assigned by the original v1 rule, used when reading
    /// catalog rows that predate explicit retention provenance.
    pub(crate) fn legacy_duration(tier: Tier) -> u64 {
        PolicyRegistry::v1_duration(tier)
    }

    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.entries.values()
    }

    pub fn at_generation(&self, asset: &Asset) -> Result<&Entry> {
        self.entries
            .get(asset)
            .ok_or_else(|| Error::Missing(format!("catalog version {asset}")))
    }

    pub fn latest(&self, key: &Id) -> Result<&Entry> {
        self.entries
            .range(
                Asset {
                    key: key.clone(),
                    generation: 0,
                }..=Asset {
                    key: key.clone(),
                    generation: u64::MAX,
                },
            )
            .next_back()
            .map(|(_, entry)| entry)
            .ok_or_else(|| Error::Missing(format!("sealed archive object {key}")))
    }

    pub(crate) fn last_generation(&self, key: &Id) -> u64 {
        self.latest(key).map_or(0, |entry| entry.asset.generation)
    }

    pub fn active_on(&self, volume: &Id) -> Vec<&Entry> {
        self.entries()
            .filter(|entry| entry.preferred().location.volume == *volume)
            .collect()
    }

    pub fn contains_record(&self, record: &Record) -> bool {
        self.entries.get(&record.asset).is_some_and(|entry| {
            entry.tier == record.tier
                && entry.digest == record.digest
                && entry.length == record.length
                && entry.archived_at == record.archived_at
                && match record.kind {
                    RecordKind::Archive => {
                        entry.original.location == record.location
                            && entry.original.operation == record.operation
                    }
                    RecordKind::Copy => entry.moves.iter().any(|placement| {
                        placement.location == record.location
                            && placement.operation == record.operation
                    }),
                }
        })
    }

    pub(crate) fn insert_sealed(
        &mut self,
        records: &[Record],
        policy: &RetentionPolicy,
    ) -> Result<usize> {
        let mut added = 0;
        for record in records {
            if record.kind != RecordKind::Archive {
                return Err(Error::Conflict(format!(
                    "copy {} requires a repair receipt",
                    record.location
                )));
            }
            if self.contains_record(record) {
                continue;
            }
            if self.entries.contains_key(&record.asset) {
                return Err(Error::Conflict(format!(
                    "another active archive identity exists for {}",
                    record.asset
                )));
            }
            let entry = Entry {
                asset: record.asset.clone(),
                tier: record.tier,
                digest: record.digest,
                length: record.length,
                archived_at: record.archived_at,
                policy: policy.id.clone(),
                retain_days: policy.duration_days(record.tier),
                policy_stamped: true,
                original: Placement {
                    location: record.location.clone(),
                    operation: record.operation.clone(),
                },
                moves: Vec::new(),
            };
            self.entries.insert(entry.asset.clone(), entry);
            added += 1;
        }
        self.validate()?;
        Ok(added)
    }

    pub(crate) fn move_preferred(&mut self, source: &ReadTicket, target: &Record) -> Result<bool> {
        let entry = self.at_generation(&source.asset)?;
        if target.kind != RecordKind::Copy
            || target.asset != source.asset
            || target.length != source.length
            || target.digest != source.digest
            || target.tier != entry.tier
            || target.archived_at != entry.archived_at
            || target.location.volume == source.location.volume
        {
            return Err(Error::Conflict(
                "repair target differs from source identity or volume boundary".into(),
            ));
        }
        entry.ticket_at(&source.location)?;
        if self.contains_record(target) {
            return Ok(false);
        }
        if entry.ticket() != *source {
            return Err(Error::Conflict(format!(
                "preferred location changed for {}",
                source.asset
            )));
        }
        let entry = self
            .entries
            .get_mut(&source.asset)
            .expect("checked catalog entry");
        entry.moves.push(Placement {
            location: target.location.clone(),
            operation: target.operation.clone(),
        });
        self.validate()?;
        Ok(true)
    }

    fn validate(&self) -> Result<()> {
        let mut all_locations = BTreeSet::new();
        for entry in self.entries.values() {
            for placement in entry.placements() {
                let key = (&placement.location.volume, placement.location.offset);
                if !all_locations.insert(key) {
                    return Err(Error::Corrupt(format!(
                        "multiple catalog placements at {}",
                        placement.location
                    )));
                }
                if entry.length > crate::volume::MAX_PAYLOAD
                    || placement.location.span() <= entry.length
                {
                    return Err(Error::Corrupt(format!(
                        "catalog length exceeds extent at {}",
                        placement.location
                    )));
                }
            }
        }
        Ok(())
    }

    /// Stamp the original v1 rule provenance onto a single entry that predates
    /// policy versioning. Generations, placements, digests, archive timestamps
    /// and retrieval tickets are left exactly as they were. Returns whether
    /// the entry was changed. Entries that already carry an explicit policy —
    /// including objects archived while a backfill is in progress — are never
    /// recomputed.
    pub(crate) fn stamp_legacy_entry(&mut self, asset: &Asset) -> Result<bool> {
        let entry = self.at_generation(asset)?;
        if entry.policy_stamped || entry.policy.as_str() != V1_POLICY {
            return Ok(false);
        }
        let days = PolicyRegistry::v1_duration(entry.tier);
        let entry = self.at_generation_mut(asset)?;
        entry.retain_days = days;
        entry.policy_stamped = true;
        Ok(true)
    }

    pub(crate) fn at_generation_mut(&mut self, asset: &Asset) -> Result<&mut Entry> {
        self.entries
            .get_mut(asset)
            .ok_or_else(|| Error::Missing(format!("catalog version {asset}")))
    }

    pub(crate) fn entry_after(&self, asset: &Asset) -> Option<&Entry> {
        use std::ops::Bound;
        self.entries
            .range((Bound::Excluded(asset), Bound::Unbounded))
            .next()
            .map(|(_, entry)| entry)
    }

    pub(crate) fn verify_policies(&self, registry: &PolicyRegistry) -> Result<()> {
        for entry in self.entries.values() {
            let policy = registry.get(&entry.policy)?;
            // Legacy rows awaiting backfill are allowed to carry the implied
            // v1 duration implicitly; once stamped they must match exactly.
            if entry.policy_stamped && entry.retain_days != policy.duration_days(entry.tier) {
                return Err(Error::Corrupt(format!(
                    "catalog entry {} retains {} days but policy {} assigns {} days to {}",
                    entry.asset,
                    entry.retain_days,
                    entry.policy,
                    policy.duration_days(entry.tier),
                    entry.tier,
                )));
            }
        }
        Ok(())
    }
}

impl Spool {
    pub fn catalog(&self) -> Result<Catalog> {
        persistence::load(&self.state("catalog/objects.v1"))
    }

    pub(crate) fn store_catalog(&self, catalog: &Catalog) -> Result<()> {
        persistence::save(&self.state("catalog/objects.v1"), catalog)
    }

    pub fn policies(&self) -> Result<PolicyRegistry> {
        self.policy_store().load()
    }

    pub(crate) fn store_policies(&self, registry: &PolicyRegistry) -> Result<()> {
        self.policy_store().save(registry)
    }

    pub(crate) fn policy_store(&self) -> PolicyStore {
        PolicyStore::new(self.state("catalog/policies.v1"))
    }

    pub fn backfill_journal(&self) -> BackfillJournal {
        BackfillJournal::new(self.state("catalog/backfill.v1"))
    }

    /// Install the built-in v1 policy registry on a freshly initialized
    /// archive. An older archive simply has no file and keeps behaving as v1.
    pub(crate) fn install_default_policies(&self) -> Result<()> {
        let store = self.policy_store();
        if !crate::fs::exists(&store.path_ref())? {
            store.save(&PolicyRegistry::default())?;
        }
        Ok(())
    }

    /// Register a new retention policy version and make it active for entries
    /// sealed from now on. Existing entries keep the policy and duration they
    /// were sealed with; activating a rule never rewrites history.
    pub fn activate_policy(&self, policy: RetentionPolicy) -> Result<PolicyRegistry> {
        let mut registry = self.policies()?;
        registry.activate(policy)?;
        self.store_policies(&registry)?;
        Ok(registry)
    }

    /// Run one bounded slice of the retention backfill. Legacy entries (rows
    /// written before policy versioning) are stamped with the original v1
    /// rule source and the exact duration that produced their deadline.
    ///
    /// The cursor is persisted before each entry is touched and the catalog is
    /// rewritten atomically after every stamp, so a controlled stop or process
    /// death always leaves a resumable position. Replaying an already-stamped
    /// entry is a no-op, which makes every boundary idempotent. Entries that
    /// already carry an explicit policy — including objects archived while a
    /// backfill is in progress — are neither recomputed nor overwritten.
    /// Generations, placements, digests, archive timestamps and retrieval
    /// tickets never change.
    pub fn backfill_retention(&self, limit: usize, fault: Fault) -> Result<BackfillReport> {
        if limit == 0 {
            return Err(Error::Invalid("backfill limit must be positive".into()));
        }
        let journal = self.backfill_journal();
        let mut catalog = self.catalog()?;
        let registry = self.policies()?;
        catalog.verify_policies(&registry)?;

        // Counters are recomputed from the live catalog on every invocation,
        // so resumes never double-count entries processed by an earlier run.
        let mut report = BackfillReport {
            stamped: catalog
                .entries()
                .filter(|entry| entry.policy_stamped)
                .count() as u64,
            scanned: 0,
            finished: false,
        };
        let mut current = match journal.load()? {
            // The cursor names the next entry to examine. If that asset is no
            // longer in the catalog (the catalog was rebuilt from a different
            // record set), resume at the first later live entry instead.
            Some(cursor) => match catalog.at_generation(&cursor.last_asset) {
                Ok(_) => cursor.last_asset,
                Err(_) => match catalog.entry_after(&cursor.last_asset) {
                    Some(entry) => entry.asset.clone(),
                    None => {
                        journal.clear()?;
                        report.finished = true;
                        return Ok(report);
                    }
                },
            },
            None => match catalog.entries().next() {
                Some(entry) => entry.asset.clone(),
                None => {
                    journal.clear()?;
                    report.finished = true;
                    return Ok(report);
                }
            },
        };

        let mut processed = 0usize;
        loop {
            // Record intent to process `current` before touching the catalog,
            // so an interruption before the atomic catalog swap still resumes
            // at the right entry.
            self.save_backfill_cursor(&journal, &current, &report)?;
            fault.check(Stop::BackfillJournal)?;

            report.scanned += 1;
            if catalog.stamp_legacy_entry(&current)? {
                report.stamped += 1;
                self.store_catalog(&catalog)?;
                fault.check(Stop::BackfillBatch)?;
                // Reflect the durable stamp in the journal so an observer
                // always sees counters consistent with the catalog.
                self.save_backfill_cursor(&journal, &current, &report)?;
            }
            processed += 1;

            let Some(next_asset) = catalog
                .entries()
                .skip_while(|candidate| candidate.asset <= current)
                .map(|candidate| candidate.asset.clone())
                .next()
            else {
                journal.clear()?;
                report.finished = true;
                return Ok(report);
            };
            if processed >= limit {
                return Ok(report);
            }
            current = next_asset;
        }
    }

    fn save_backfill_cursor(
        &self,
        journal: &BackfillJournal,
        current: &Asset,
        report: &BackfillReport,
    ) -> Result<()> {
        journal.save(&BackfillCursor {
            last_asset: current.clone(),
            stamped: report.stamped,
            scanned: report.scanned,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackfillReport {
    pub stamped: u64,
    pub scanned: u64,
    pub finished: bool,
}
