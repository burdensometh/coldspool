mod persistence;
mod policy;

use crate::{
    Asset, Digest, Error, Id, Result, Spool, Tier,
    volume::{Location, ReadTicket, Record, RecordKind},
};
pub use policy::{Retention, RetentionState};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    pub location: Location,
    pub operation: Id,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub asset: Asset,
    pub tier: Tier,
    pub digest: Digest,
    pub length: u64,
    pub archived_at: u64,
    pub original: Placement,
    pub moves: Vec<Placement>,
}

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
        Retention::v1(self.tier, self.archived_at)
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

pub(crate) enum ReconcileOutcome {
    Added,
    Existing,
    Conflict(String),
}

impl Catalog {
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

    pub(crate) fn insert_sealed(&mut self, records: &[Record]) -> Result<usize> {
        let mut added = 0;
        for record in records {
            if record.kind != RecordKind::Archive {
                return Err(Error::Conflict(format!(
                    "copy {} requires a repair receipt",
                    record.location
                )));
            }
            if let ReconcileOutcome::Added = self.reconcile_record(record)? {
                added += 1;
            }
        }
        Ok(added)
    }

    /// Admit one sealed original record at its recorded position. A record that is already known
    /// is left untouched, and a different active archive under the same identity is reported as a
    /// conflict instead of replacing the existing entry.
    pub(crate) fn reconcile_record(&mut self, record: &Record) -> Result<ReconcileOutcome> {
        if record.kind != RecordKind::Archive {
            return Err(Error::Conflict(format!(
                "copy {} requires a repair receipt",
                record.location
            )));
        }
        if self.contains_record(record) {
            return Ok(ReconcileOutcome::Existing);
        }
        if let Some(entry) = self.entries.get(&record.asset) {
            let location = &entry.original.location;
            let detail = if entry.digest != record.digest || entry.length != record.length {
                format!(
                    "{} already archived with a different digest or length, not {}",
                    record.asset, record.location
                )
            } else {
                format!(
                    "{} already archived at {location}, not {}",
                    record.asset, record.location
                )
            };
            return Ok(ReconcileOutcome::Conflict(detail));
        }
        let entry = Entry {
            asset: record.asset.clone(),
            tier: record.tier,
            digest: record.digest,
            length: record.length,
            archived_at: record.archived_at,
            original: Placement {
                location: record.location.clone(),
                operation: record.operation.clone(),
            },
            moves: Vec::new(),
        };
        self.entries.insert(entry.asset.clone(), entry);
        self.validate()?;
        Ok(ReconcileOutcome::Added)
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
}

impl Spool {
    pub fn catalog(&self) -> Result<Catalog> {
        persistence::load(&self.state("catalog/objects.v1"))
    }

    pub(crate) fn store_catalog(&self, catalog: &Catalog) -> Result<()> {
        persistence::save(&self.state("catalog/objects.v1"), catalog)
    }
}
