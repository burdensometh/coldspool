use super::{Catalog, Entry, Placement, V1_POLICY};
use crate::{Asset, Error, Id, Result, Tier, volume::Location, wire};
use std::{
    collections::{BTreeMap, btree_map::Entry as MapEntry},
    fmt::Write,
    path::Path,
};

const HEADER: &str = "COLD-SPOOL-CATALOG-V1";

pub(super) fn load(path: &Path) -> Result<Catalog> {
    let rows = match wire::rows(path, HEADER) {
        Ok(rows) => rows,
        Err(error) if error.is_missing_file() => return Ok(Catalog::default()),
        Err(error) => return Err(error),
    };
    let mut entries: BTreeMap<Asset, Entry> = BTreeMap::new();
    for row in rows {
        let (tag, contents) = row
            .split_once('\t')
            .ok_or_else(|| Error::Corrupt("catalog row missing tag".into()))?;
        match tag {
            "A" => {
                // Original v1 rows carry ten fields and imply the built-in v1
                // retention rule. Stamped rows append the policy id and the
                // tier duration in days that explained their deadline.
                let fields: Vec<&str> = contents.split('\t').collect();
                let entry = match fields.as_slice() {
                    [
                        key,
                        generation,
                        tier,
                        length,
                        digest,
                        archived_at,
                        volume,
                        offset,
                        end,
                        operation,
                    ] => {
                        let asset = decode_asset(key, generation)?;
                        let tier: Tier = wire::parsed(tier, "archive tier")?;
                        let original = decode_location(volume, offset, end, operation)?;
                        Entry {
                            asset: asset.clone(),
                            tier,
                            digest: wire::parsed(digest, "archive digest")?,
                            length: wire::number(length, "archive bytes")?,
                            archived_at: wire::number(archived_at, "archive timestamp")?,
                            policy: Id::new(V1_POLICY).expect("v1 is a valid identifier"),
                            retain_days: Catalog::legacy_duration(tier),
                            policy_stamped: false,
                            original,
                            moves: Vec::new(),
                        }
                    }
                    [
                        key,
                        generation,
                        tier,
                        length,
                        digest,
                        archived_at,
                        volume,
                        offset,
                        end,
                        operation,
                        policy,
                        retain_days,
                    ] => {
                        let asset = decode_asset(key, generation)?;
                        let original = decode_location(volume, offset, end, operation)?;
                        let retain_days = wire::number(retain_days, "retention duration days")?;
                        if retain_days == 0 {
                            return Err(Error::Corrupt(
                                "catalog retention duration must be positive".into(),
                            ));
                        }
                        Entry {
                            asset: asset.clone(),
                            tier: wire::parsed(tier, "archive tier")?,
                            digest: wire::parsed(digest, "archive digest")?,
                            length: wire::number(length, "archive bytes")?,
                            archived_at: wire::number(archived_at, "archive timestamp")?,
                            policy: wire::parsed(policy, "retention policy id")?,
                            retain_days,
                            policy_stamped: true,
                            original,
                            moves: Vec::new(),
                        }
                    }
                    _ => {
                        return Err(Error::Corrupt(format!(
                            "catalog archive row has {} fields, expected 10 or 12",
                            fields.len()
                        )));
                    }
                };
                match entries.entry(entry.asset.clone()) {
                    MapEntry::Vacant(target) => {
                        target.insert(entry);
                    }
                    MapEntry::Occupied(existing) => {
                        return Err(Error::Corrupt(format!(
                            "duplicate catalog object {}",
                            existing.key()
                        )));
                    }
                }
            }
            "M" => {
                let [key, generation, volume, offset, end, operation] = wire::fields(contents)?;
                let asset = decode_asset(key, generation)?;
                let entry = entries.get_mut(&asset).ok_or_else(|| {
                    Error::Corrupt(format!("move without archive identity for {asset}"))
                })?;
                entry
                    .moves
                    .push(decode_location(volume, offset, end, operation)?);
            }
            _ => return Err(Error::Corrupt(format!("unknown catalog row {tag:?}"))),
        }
    }
    let catalog = Catalog { entries };
    catalog.validate()?;
    Ok(catalog)
}

fn decode_asset(key: &str, generation: &str) -> Result<Asset> {
    Asset::new(
        wire::parsed(key, "object key")?,
        wire::number(generation, "object generation")?,
    )
    .map_err(|error| Error::Corrupt(error.to_string()))
}

fn decode_location(volume: &str, offset: &str, end: &str, operation: &str) -> Result<Placement> {
    let location = Location::new(
        wire::parsed(volume, "volume id")?,
        wire::number(offset, "media offset")?,
        wire::number(end, "media end")?,
    )?;
    Ok(Placement {
        location,
        operation: wire::parsed(operation, "placement operation")?,
    })
}

pub(super) fn save(path: &Path, catalog: &Catalog) -> Result<()> {
    let mut body = String::new();
    for entry in catalog.entries() {
        let placement = &entry.original;
        let loc = &placement.location;
        writeln!(
            body,
            "A\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            entry.asset.key,
            entry.asset.generation,
            entry.tier,
            entry.length,
            entry.digest,
            entry.archived_at,
            loc.volume,
            loc.offset,
            loc.end,
            placement.operation,
            entry.policy,
            entry.retain_days,
        )
        .expect("string write");
        for placement in &entry.moves {
            let loc = &placement.location;
            writeln!(
                body,
                "M\t{}\t{}\t{}\t{}\t{}\t{}",
                entry.asset.key,
                entry.asset.generation,
                loc.volume,
                loc.offset,
                loc.end,
                placement.operation,
            )
            .expect("string write");
        }
    }
    wire::store(path, HEADER, &body)
}
