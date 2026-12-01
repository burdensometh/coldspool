//! Durable intent and receipt records for batches that span a volume sequence.
//!
//! A spanned batch is described by a plan written before the first object is
//! appended. The plan fixes the ordered volume sequence and, for every input in
//! order, the key, tier, length and digest. Committed media is authoritative for
//! progress: the confirmed prefix of a batch is recovered by scanning the
//! sequence volumes for records carrying the batch operation. Once every object
//! is committed and every used volume is sealed, the plan is replaced by a
//! receipt that records each object's actual volume, generation and extent.

use crate::{Digest, Error, Id, Result, Tier, volume::Location, wire};
use std::{fmt::Write, path::Path};

const PLAN_HEADER: &str = "COLD-SPOOL-SPAN-PLAN-V1";
const RECEIPT_HEADER: &str = "COLD-SPOOL-SPAN-RECEIPT-V1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PlanObject {
    pub(super) key: Id,
    pub(super) tier: Tier,
    pub(super) length: u64,
    pub(super) digest: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Plan {
    pub(super) batch: Id,
    pub(super) archived_at: u64,
    pub(super) volumes: Vec<Id>,
    pub(super) objects: Vec<PlanObject>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ReceiptObject {
    pub(super) key: Id,
    pub(super) generation: u64,
    pub(super) tier: Tier,
    pub(super) location: Location,
    pub(super) length: u64,
    pub(super) digest: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Receipt {
    pub(super) batch: Id,
    pub(super) archived_at: u64,
    pub(super) sequence: Vec<Id>,
    pub(super) objects: Vec<ReceiptObject>,
}

pub(super) fn plan_path(root: &Path, batch: &Id) -> std::path::PathBuf {
    root.join("ingest").join(format!("span-{batch}.plan.v1"))
}

pub(super) fn receipt_path(root: &Path, batch: &Id) -> std::path::PathBuf {
    root.join("ingest").join(format!("span-{batch}.receipt.v1"))
}

pub(super) fn save_plan(path: &Path, plan: &Plan) -> Result<()> {
    let mut body = String::new();
    writeln!(
        body,
        "{}\t{}\t{}",
        plan.batch,
        plan.archived_at,
        plan.volumes
            .iter()
            .map(|volume| volume.as_str())
            .collect::<Vec<_>>()
            .join(",")
    )
    .expect("string write");
    for item in &plan.objects {
        writeln!(
            body,
            "{}\t{}\t{}\t{}",
            item.key, item.tier, item.length, item.digest
        )
        .expect("string write");
    }
    wire::store(path, PLAN_HEADER, &body)
}

pub(super) fn load_plan(path: &Path) -> Result<Option<Plan>> {
    let Some(rows) = optional_rows(path, PLAN_HEADER)? else {
        return Ok(None);
    };
    let (identity, object_rows) = rows
        .split_first()
        .ok_or_else(|| Error::Corrupt("empty span plan".into()))?;
    let [batch, archived_at, volumes] = wire::fields(identity)?;
    let volumes = volumes
        .split(',')
        .map(|volume| wire::parsed(volume, "span volume"))
        .collect::<Result<Vec<Id>>>()?;
    if volumes.is_empty() {
        return Err(Error::Corrupt("span plan has no volumes".into()));
    }
    let mut objects = Vec::with_capacity(object_rows.len());
    for row in object_rows {
        let [key, tier, length, digest] = wire::fields(row)?;
        objects.push(PlanObject {
            key: wire::parsed(key, "span key")?,
            tier: wire::parsed(tier, "span tier")?,
            length: wire::number(length, "span length")?,
            digest: wire::parsed(digest, "span digest")?,
        });
    }
    if objects.is_empty() {
        return Err(Error::Corrupt("span plan has no objects".into()));
    }
    Ok(Some(Plan {
        batch: wire::parsed(batch, "span batch")?,
        archived_at: wire::number(archived_at, "span archive timestamp")?,
        volumes,
        objects,
    }))
}

pub(super) fn save_receipt(path: &Path, receipt: &Receipt) -> Result<()> {
    let mut body = String::new();
    writeln!(
        body,
        "{}\t{}\t{}",
        receipt.batch,
        receipt.archived_at,
        receipt
            .sequence
            .iter()
            .map(|volume| volume.as_str())
            .collect::<Vec<_>>()
            .join(",")
    )
    .expect("string write");
    for item in &receipt.objects {
        let location = &item.location;
        writeln!(
            body,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            item.key,
            item.generation,
            item.tier,
            location.volume,
            location.offset,
            location.end,
            item.length,
            item.digest,
        )
        .expect("string write");
    }
    wire::store(path, RECEIPT_HEADER, &body)
}

pub(super) fn load_receipt(path: &Path) -> Result<Option<Receipt>> {
    let Some(rows) = optional_rows(path, RECEIPT_HEADER)? else {
        return Ok(None);
    };
    let (identity, object_rows) = rows
        .split_first()
        .ok_or_else(|| Error::Corrupt("empty span receipt".into()))?;
    let [batch, archived_at, sequence] = wire::fields(identity)?;
    let sequence = sequence
        .split(',')
        .map(|volume| wire::parsed(volume, "span volume"))
        .collect::<Result<Vec<Id>>>()?;
    let mut objects = Vec::with_capacity(object_rows.len());
    for row in object_rows {
        let [key, generation, tier, volume, offset, end, length, digest] = wire::fields(row)?;
        let location = Location::new(
            wire::parsed(volume, "span volume")?,
            wire::number(offset, "span offset")?,
            wire::number(end, "span end")?,
        )?;
        objects.push(ReceiptObject {
            key: wire::parsed(key, "span key")?,
            generation: wire::number(generation, "span generation")?,
            tier: wire::parsed(tier, "span tier")?,
            location,
            length: wire::number(length, "span length")?,
            digest: wire::parsed(digest, "span digest")?,
        });
    }
    let receipt = Receipt {
        batch: wire::parsed(batch, "span batch")?,
        archived_at: wire::number(archived_at, "span archive timestamp")?,
        sequence,
        objects,
    };
    if receipt.objects.is_empty() {
        return Err(Error::Corrupt("span receipt has no objects".into()));
    }
    Ok(Some(receipt))
}

fn optional_rows(path: &Path, header: &str) -> Result<Option<Vec<String>>> {
    match wire::rows(path, header) {
        Ok(rows) => Ok(Some(rows)),
        Err(error) if error.is_missing_file() => Ok(None),
        Err(error) => Err(error),
    }
}
