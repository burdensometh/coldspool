//! Per-open-volume auxiliary index.
//!
//! The native v1 volume only records frames and, once sealed, a sequential index. While a volume
//! is open there is no index, so the writer and receipt lookups would otherwise have to re-read
//! every committed frame from the header. This auxiliary index is a *derived* state: it is always
//! rebuildable from the committed media bytes and is only trusted when its watermark snapshot
//! agrees with the independent `.watermark` file. A missing or stale auxiliary index therefore
//! degrades to one full scan (the native v1 path) and is then re-established.

use super::{Location, Record, RecordKind, Watermark};
use crate::{Asset, Digest, Error, Id, Result, Tier, fs, wire};
use std::{
    collections::BTreeMap,
    fmt::Write,
    path::{Path, PathBuf},
};

const KEYS_HEADER: &str = "COLD-SPOOL-VOLUME-KEYS-V1";
const BATCH_HEADER: &str = "COLD-SPOOL-VOLUME-BATCH-V1";
const AUX_DIR: &str = ".aux";

/// Watermark-synchronized summary of an open volume's committed frames.
#[derive(Clone, Debug)]
pub(super) struct AuxState {
    pub(super) records: u64,
    pub(super) data_end: u64,
    pub(super) batches: u64,
    pub(super) copies: u64,
    pub(super) keys: BTreeMap<Id, u64>,
}

fn root_dir(root: &Path) -> PathBuf {
    root.join(AUX_DIR)
}

fn keys_path(root: &Path, volume: &Id) -> PathBuf {
    root_dir(root).join(format!("{volume}.keys.v1"))
}

fn batch_dir(root: &Path, volume: &Id) -> PathBuf {
    root_dir(root).join(volume.as_str())
}

fn batch_path(root: &Path, volume: &Id, batch: &Id) -> PathBuf {
    batch_dir(root, volume).join(format!("{batch}.v1"))
}

/// Errors we can recover from by rebuilding the derived state from media.
pub(super) fn rebuildable(error: &Error) -> bool {
    matches!(error, Error::Corrupt(_) | Error::Invalid(_))
}

/// Load the keys snapshot, but only when it describes exactly the committed watermark. A stale
/// snapshot means a commit or auxiliary write was interrupted, so the caller rebuilds.
pub(super) fn load(root: &Path, volume: &Id, watermark: Watermark) -> Result<Option<AuxState>> {
    let path = keys_path(root, volume);
    let rows = match wire::rows(&path, KEYS_HEADER) {
        Ok(rows) => rows,
        Err(error) if error.is_missing_file() => return Ok(None),
        Err(error) if rebuildable(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    let Some((head, keys)) = rows.split_first() else {
        return Err(Error::Corrupt("empty auxiliary keys snapshot".into()));
    };
    let [tag, stored_volume, records, data_end, batches, copies] = wire::fields(head)?;
    if tag != "V" || stored_volume != volume.as_str() {
        return Err(Error::Corrupt(format!(
            "auxiliary keys identity differs for {volume}"
        )));
    }
    let records: u64 = wire::number(records, "auxiliary record count")?;
    let data_end: u64 = wire::number(data_end, "auxiliary data end")?;
    let batches: u64 = wire::number(batches, "auxiliary batch count")?;
    let copies: u64 = wire::number(copies, "auxiliary copy count")?;
    if records != watermark.records || data_end != watermark.data_end {
        return Ok(None);
    }
    if copies > records || batches > records {
        return Err(Error::Corrupt(
            "auxiliary counts exceed committed records".into(),
        ));
    }
    let mut generations = BTreeMap::new();
    for row in keys {
        let [tag, key, generation] = wire::fields(row)?;
        if tag != "K" {
            return Err(Error::Corrupt("unknown auxiliary key row".into()));
        }
        let key: Id = wire::parsed(key, "auxiliary object key")?;
        let generation: u64 = wire::number(generation, "auxiliary generation")?;
        if generation == 0 || generations.insert(key, generation).is_some() {
            return Err(Error::Corrupt(
                "invalid or duplicate auxiliary object key".into(),
            ));
        }
    }
    Ok(Some(AuxState {
        records,
        data_end,
        batches,
        copies,
        keys: generations,
    }))
}

fn store(root: &Path, volume: &Id, state: &AuxState) -> Result<()> {
    let dir = root_dir(root);
    fs::dir(&dir)?;
    let mut body = format!(
        "V\t{}\t{}\t{}\t{}\t{}\n",
        volume, state.records, state.data_end, state.batches, state.copies
    );
    for (key, generation) in &state.keys {
        writeln!(body, "K\t{key}\t{generation}").expect("string write");
    }
    wire::store(&keys_path(root, volume), KEYS_HEADER, &body)
}

/// Number of auxiliary batch files currently on disk. Used to distinguish a genuinely absent
/// batch from an interrupted auxiliary publication.
pub(super) fn batch_count(root: &Path, volume: &Id) -> Result<u64> {
    let dir = batch_dir(root, volume);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(Error::io("list auxiliary batches", &dir, error)),
    };
    let mut count = 0;
    for entry in entries {
        let entry = entry.map_err(|error| Error::io("read auxiliary batch entry", &dir, error))?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.ends_with(".v1"))
        {
            count += 1;
        }
    }
    Ok(count)
}

/// Load one committed batch. `None` means no auxiliary file records it. A file whose records fall
/// outside the committed watermark is rejected so the caller rebuilds from confirmed bytes only.
pub(super) fn load_batch(
    root: &Path,
    volume: &Id,
    batch: &Id,
    watermark: Watermark,
) -> Result<Option<Vec<Record>>> {
    let path = batch_path(root, volume, batch);
    let rows = match wire::rows(&path, BATCH_HEADER) {
        Ok(rows) => rows,
        Err(error) if error.is_missing_file() => return Ok(None),
        Err(error) => return Err(error),
    };
    let Some((head, items)) = rows.split_first() else {
        return Err(Error::Corrupt("empty auxiliary batch".into()));
    };
    let [tag, stored_volume, stored_batch, records_after, data_end_after, count] =
        wire::fields(head)?;
    if tag != "V" || stored_volume != volume.as_str() || stored_batch != batch.as_str() {
        return Err(Error::Corrupt(format!(
            "auxiliary batch identity differs for {volume}/{batch}"
        )));
    }
    let records_after: u64 = wire::number(records_after, "batch record count")?;
    let data_end_after: u64 = wire::number(data_end_after, "batch data end")?;
    let count: u64 = wire::number(count, "batch row count")?;
    if records_after > watermark.records || data_end_after > watermark.data_end {
        return Err(Error::Corrupt(
            "auxiliary batch extends past the committed watermark".into(),
        ));
    }
    if count == 0 || count != items.len() as u64 || count > records_after {
        return Err(Error::Corrupt(
            "auxiliary batch row count is inconsistent".into(),
        ));
    }
    let mut records = Vec::with_capacity(count as usize);
    let mut expected = None;
    for row in items {
        let record = decode_record(row, volume)?;
        if record.operation != *batch {
            return Err(Error::Corrupt(format!(
                "auxiliary batch row belongs to {}",
                record.operation
            )));
        }
        if expected.is_some_and(|offset| record.location.offset != offset) {
            return Err(Error::Corrupt(
                "auxiliary batch rows are not contiguous".into(),
            ));
        }
        expected = Some(record.location.end);
        records.push(record);
    }
    if expected != Some(data_end_after) {
        return Err(Error::Corrupt(
            "auxiliary batch does not reach its committed end".into(),
        ));
    }
    Ok(Some(records))
}

fn store_batch(
    root: &Path,
    volume: &Id,
    batch: &Id,
    records_after: u64,
    records: &[Record],
) -> Result<()> {
    let data_end_after = records
        .last()
        .ok_or_else(|| Error::Corrupt("an auxiliary batch needs at least one record".into()))?
        .location
        .end;
    let dir = batch_dir(root, volume);
    fs::dir(&dir)?;
    let mut body = format!(
        "V\t{}\t{}\t{}\t{}\t{}\n",
        volume,
        batch,
        records_after,
        data_end_after,
        records.len()
    );
    for record in records {
        body.push_str(&encode_record(record));
    }
    wire::store(&batch_path(root, volume, batch), BATCH_HEADER, &body)
}

fn encode_record(record: &Record) -> String {
    let kind = match record.kind {
        RecordKind::Archive => 0,
        RecordKind::Copy => 1,
    };
    format!(
        "R\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
        kind,
        record.asset.key,
        record.asset.generation,
        record.tier,
        record.length,
        record.digest,
        record.archived_at,
        record.location.offset,
        record.location.end,
        record.operation,
    )
}

fn decode_record(row: &str, volume: &Id) -> Result<Record> {
    let [
        tag,
        kind,
        key,
        generation,
        tier,
        length,
        digest,
        archived_at,
        offset,
        end,
        operation,
    ] = wire::fields(row)?;
    if tag != "R" {
        return Err(Error::Corrupt("unknown auxiliary record row".into()));
    }
    let kind = match wire::number::<u8>(kind, "auxiliary record kind")? {
        0 => RecordKind::Archive,
        1 => RecordKind::Copy,
        value => {
            return Err(Error::Corrupt(format!(
                "unknown auxiliary record kind {value}"
            )));
        }
    };
    let asset = Asset::new(
        wire::parsed(key, "auxiliary record key")?,
        wire::number(generation, "auxiliary record generation")?,
    )
    .map_err(|error| Error::Corrupt(error.to_string()))?;
    let location = Location::new(
        volume.clone(),
        wire::number(offset, "auxiliary record offset")?,
        wire::number(end, "auxiliary record end")?,
    )?;
    Ok(Record {
        kind,
        asset,
        tier: wire::parsed::<Tier>(tier, "auxiliary record tier")?,
        operation: wire::parsed(operation, "auxiliary record operation")?,
        digest: wire::parsed::<Digest>(digest, "auxiliary record digest")?,
        length: wire::number(length, "auxiliary record length")?,
        archived_at: wire::number(archived_at, "auxiliary record timestamp")?,
        location,
    })
}

/// Rebuild the whole derived index from the committed frames of one scan.
pub(super) fn rebuild(
    root: &Path,
    volume: &Id,
    watermark: Watermark,
    records: Vec<Record>,
) -> Result<AuxState> {
    if records.len() as u64 != watermark.records {
        return Err(Error::Corrupt(
            "committed scan disagrees with the watermark record count".into(),
        ));
    }
    let mut groups: BTreeMap<Id, (Vec<Record>, u64)> = BTreeMap::new();
    let mut keys: BTreeMap<Id, u64> = BTreeMap::new();
    let mut copies = 0u64;
    let mut index = 0u64;
    for record in records {
        index += 1;
        match record.kind {
            RecordKind::Archive => {
                let highest = keys.entry(record.asset.key.clone()).or_insert(0);
                *highest = (*highest).max(record.asset.generation);
            }
            RecordKind::Copy => copies += 1,
        }
        let group = groups
            .entry(record.operation.clone())
            .or_insert_with(|| (Vec::new(), 0));
        group.0.push(record);
        group.1 = index;
    }
    for (operation, (items, _)) in &groups {
        let mut expected = items[0].location.offset;
        for item in items {
            if item.location.offset != expected {
                return Err(Error::Corrupt(format!(
                    "batch {operation} is not contiguous"
                )));
            }
            expected = item.location.end;
        }
    }
    let dir = batch_dir(root, volume);
    fs::dir(&dir)?;
    prune_batches(root, volume, &groups)?;
    for (operation, (items, records_after)) in &groups {
        store_batch(root, volume, operation, *records_after, items)?;
    }
    let state = AuxState {
        records: watermark.records,
        data_end: watermark.data_end,
        batches: groups.len() as u64,
        copies,
        keys,
    };
    store(root, volume, &state)?;
    Ok(state)
}

fn prune_batches(
    root: &Path,
    volume: &Id,
    groups: &BTreeMap<Id, (Vec<Record>, u64)>,
) -> Result<()> {
    let dir = batch_dir(root, volume);
    let entries = std::fs::read_dir(&dir)
        .map_err(|error| Error::io("list auxiliary batches", &dir, error))?;
    for entry in entries {
        let entry = entry.map_err(|error| Error::io("read auxiliary batch entry", &dir, error))?;
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".v1") else {
            continue;
        };
        let Ok(batch) = stem.parse::<Id>() else {
            continue;
        };
        if !groups.contains_key(&batch) {
            fs::remove_if_exists(&path)?;
        }
    }
    Ok(())
}

/// Extend the derived index after a confirmed append. Batch files are written before the keys
/// snapshot so a snapshot that matches the watermark implies every referenced batch is durable.
pub(super) fn record_append(
    root: &Path,
    volume: &Id,
    prior: &AuxState,
    watermark: Watermark,
    records: &[Record],
) -> Result<AuxState> {
    if records.is_empty()
        || watermark.records != prior.records + records.len() as u64
        || watermark.data_end != records.last().map(|record| record.location.end).unwrap_or(0)
    {
        return Err(Error::Corrupt(
            "confirmed append disagrees with the auxiliary snapshot".into(),
        ));
    }
    let mut expected = prior.data_end;
    for record in records {
        if record.location.offset != expected {
            return Err(Error::Corrupt(
                "appended records do not extend the committed end".into(),
            ));
        }
        expected = record.location.end;
    }
    if expected != watermark.data_end {
        return Err(Error::Corrupt(
            "appended records do not reach the new watermark".into(),
        ));
    }

    let mut groups: BTreeMap<Id, Vec<Record>> = BTreeMap::new();
    for record in records {
        groups
            .entry(record.operation.clone())
            .or_default()
            .push(record.clone());
    }
    let mut state = prior.clone();
    for (operation, items) in &groups {
        if fs::exists(&batch_path(root, volume, operation))? {
            return Err(Error::Conflict(format!(
                "auxiliary batch {volume}/{operation} already exists"
            )));
        }
        store_batch(root, volume, operation, watermark.records, items)?;
        state.batches += 1;
    }
    for record in records {
        match record.kind {
            RecordKind::Archive => {
                let highest = state.keys.entry(record.asset.key.clone()).or_insert(0);
                *highest = (*highest).max(record.asset.generation);
            }
            RecordKind::Copy => state.copies += 1,
        }
    }
    state.records = watermark.records;
    state.data_end = watermark.data_end;
    store(root, volume, &state)?;
    Ok(state)
}
