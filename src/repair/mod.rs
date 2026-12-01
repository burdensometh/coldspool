mod audit;
mod journal;

use crate::volume::{
    Drive, NewRecord, ReadTicket, Record, RecordKind, TailSummary, Trace, VolumeInfo, VolumeState,
};
use crate::{Asset, Error, Fault, Id, Result, Spool, Stop, fs};
use std::collections::BTreeSet;

pub use audit::{Audit, Finding, FindingKind, Severity};
pub use journal::{Receipt, TrimReceipt};

#[derive(Debug)]
pub struct Inspection {
    pub info: VolumeInfo,
    pub readable_records: usize,
    pub unpublished_records: usize,
    pub tail: TailSummary,
    pub retired: bool,
}

#[derive(Debug)]
pub struct Verification {
    pub volume: Id,
    pub checked: usize,
    pub issues: Vec<String>,
    pub trace: Trace,
}

#[derive(Debug)]
pub struct Inventory {
    pub inspections: Vec<Inspection>,
    pub issues: Vec<String>,
    pub pending_requests: Vec<Id>,
    pub pending_repairs: Vec<Id>,
    pub pending_trims: Vec<Id>,
}

#[derive(Debug)]
pub struct RetirePlan {
    pub volume: Id,
    pub active_assets: Vec<Asset>,
    pub outstanding: Vec<Id>,
    pub active_bytes: u64,
    pub repairs: Vec<Id>,
}

impl RetirePlan {
    pub fn can_retire(&self) -> bool {
        self.active_assets.is_empty() && self.outstanding.is_empty() && self.repairs.is_empty()
    }
}

impl Spool {
    /// Report the confirmed watermark, the complete and digest-verified frames past it that are
    /// awaiting disposal, and the first position that cannot be confirmed. Bytes past the
    /// watermark are never reported as archived.
    pub fn inspect_volume(&self, volume: &Id) -> Result<Inspection> {
        let catalog = self.catalog()?;
        self.inspect_with_catalog(volume, &catalog)
    }

    fn inspect_with_catalog(
        &self,
        volume: &Id,
        catalog: &crate::catalog::Catalog,
    ) -> Result<Inspection> {
        let media = self.media();
        let info = media.info(volume)?;
        let records = media.records(volume)?;
        let sealed = info.state() == VolumeState::Sealed;
        let unpublished_records = records
            .iter()
            .filter(|item| !catalog.contains_record(item))
            .count();
        let retired = media.retired(volume)?;
        Ok(Inspection {
            info,
            readable_records: if sealed && !retired { records.len() } else { 0 },
            unpublished_records,
            tail: media.inspect_tail(volume)?,
            retired,
        })
    }

    pub fn inventory(&self) -> Result<Inventory> {
        let catalog = self.catalog()?;
        let media = self.media();
        let mut report = Inventory {
            inspections: Vec::new(),
            issues: Vec::new(),
            pending_requests: Vec::new(),
            pending_repairs: Vec::new(),
            pending_trims: Vec::new(),
        };
        for id in media.volume_ids()? {
            match self.inspect_with_catalog(&id, &catalog) {
                Ok(inspection) => report.inspections.push(inspection),
                Err(error) => report.issues.push(format!("{id}: {error}")),
            }
        }
        for request in self.requests()? {
            if !request.state.is_terminal() {
                report.pending_requests.push(request.id);
            }
        }
        for plan in self.unfinished_repairs()? {
            report.pending_repairs.push(plan.operation);
        }
        for operation in self.unfinished_trims()? {
            report.pending_trims.push(operation);
        }
        Ok(report)
    }

    fn unfinished_trims(&self) -> Result<Vec<Id>> {
        let trim_dir = self.path().join("repair").join("trim");
        if !fs::exists(&trim_dir)? {
            return Ok(Vec::new());
        }
        let names = std::fs::read_dir(&trim_dir)
            .map_err(|error| Error::io("list trim plans", &trim_dir, error))?;
        let mut result = Vec::new();
        for candidate in names {
            let candidate =
                candidate.map_err(|error| Error::io("read trim plan entry", &trim_dir, error))?;
            let name = candidate.file_name();
            let Some(id) = name.to_str().and_then(|name| name.strip_suffix(".plan.v1")) else {
                continue;
            };
            let operation: Id = crate::wire::parsed(id, "trim plan file")?;
            let plan = journal::load_trim_plan(&candidate.path())?
                .ok_or_else(|| Error::Corrupt(format!("trim plan {operation} vanished")))?;
            if plan.operation != operation {
                return Err(Error::Corrupt(format!(
                    "trim plan identity differs for {operation}"
                )));
            }
            if journal::load_trim_receipt(&self.trim_receipt_path(&operation))?.is_none() {
                result.push(operation);
            }
        }
        result.sort();
        Ok(result)
    }

    pub fn trim_volume(&self, operation: &Id, id: &Id, fault: Fault) -> Result<TrimReceipt> {
        if self.media().info(id)?.state() != VolumeState::Open {
            return Err(Error::Conflict(format!(
                "sealed volume {id} cannot be trimmed"
            )));
        }
        let trim_dir = self.path().join("repair").join("trim");
        fs::dir(&trim_dir)?;
        let plan_path = self.trim_plan_path(operation);
        let receipt_path = self.trim_receipt_path(operation);
        if let Some(receipt) = journal::load_trim_receipt(&receipt_path)? {
            if receipt.operation != *operation {
                return Err(Error::Corrupt(format!(
                    "trim receipt identity differs for {operation}"
                )));
            }
            if receipt.volume != *id {
                return Err(Error::Conflict(format!(
                    "trim {operation} was recorded against volume {}",
                    receipt.volume
                )));
            }
            // A retried cleanup finds the receipt of its first run. If uncommitted bytes have
            // reappeared the identifier is being reused for a different tail.
            if self.media().info(id)?.extra_bytes() != 0 {
                return Err(Error::Conflict(format!(
                    "trim {operation} already completed and {id} has new uncommitted bytes"
                )));
            }
            fs::remove_if_exists(&plan_path)?;
            return Ok(receipt);
        }
        let plan = match journal::load_trim_plan(&plan_path)? {
            Some(plan) => {
                if plan.operation != *operation {
                    return Err(Error::Corrupt(format!(
                        "trim plan identity differs for {operation}"
                    )));
                }
                if plan.volume != *id {
                    return Err(Error::Conflict(format!(
                        "trim {operation} is reserved for volume {}",
                        plan.volume
                    )));
                }
                plan
            }
            None => {
                let (offset, bytes, digest) = self.media().uncommitted_image(id)?;
                let plan = journal::TrimPlan {
                    operation: operation.clone(),
                    volume: id.clone(),
                    offset,
                    bytes,
                    digest,
                };
                journal::save_trim_plan(&plan_path, &plan)?;
                plan
            }
        };
        let receipt = plan.receipt();
        let already_removed =
            self.media()
                .confirm_uncommitted(id, plan.offset, plan.bytes, plan.digest)?;
        if !already_removed {
            self.media().truncate_uncommitted(id, plan.offset)?;
        }
        fault.check(Stop::TrimTruncate)?;
        journal::save_trim_receipt(&receipt_path, &receipt)?;
        fs::remove_if_exists(&plan_path)?;
        Ok(receipt)
    }

    /// Re-read an existing trim receipt without repeating the cleanup.
    pub fn trim_receipt(&self, operation: &Id) -> Result<TrimReceipt> {
        journal::load_trim_receipt(&self.trim_receipt_path(operation))?
            .ok_or_else(|| Error::Missing(format!("trim receipt {operation}")))
    }

    fn trim_plan_path(&self, operation: &Id) -> std::path::PathBuf {
        self.path()
            .join("repair")
            .join("trim")
            .join(format!("{operation}.plan.v1"))
    }

    fn trim_receipt_path(&self, operation: &Id) -> std::path::PathBuf {
        self.path()
            .join("repair")
            .join("trim")
            .join(format!("{operation}.receipt.v1"))
    }

    pub fn verify_volume(&self, id: &Id) -> Result<Verification> {
        let media = self.media();
        let catalog = self.catalog()?;
        let mut report = Verification {
            volume: id.clone(),
            checked: 0,
            issues: Vec::new(),
            trace: Trace::default(),
        };
        let mut drive = Drive::new(self.config().drive.clone());
        if let Err(error) = drive.mount(&media, id) {
            report.issues.push(error.to_string());
            return Ok(report);
        }
        let records = match media.records(id) {
            Ok(records) => records,
            Err(error) => {
                report.issues.push(error.to_string());
                drive.unmount();
                report.trace = drive.into_trace();
                return Ok(report);
            }
        };
        let mut media_assets = BTreeSet::new();
        for record in records {
            report.checked += 1;
            if catalog.contains_record(&record) {
                media_assets.insert((record.asset.clone(), record.location.clone()));
            } else {
                report.issues.push(format!(
                    "unpublished {} at {}",
                    record.asset, record.location
                ));
            }
            let ticket = ticket(&record);
            if let Err(error) = drive.mount(&media, id).and_then(|()| drive.read(&ticket)) {
                report
                    .issues
                    .push(format!("{} at {}: {error}", record.asset, record.location));
            }
        }
        for entry in catalog.entries() {
            for placement in entry
                .placements()
                .filter(|item| item.location.volume == *id)
            {
                if !media_assets.contains(&(entry.asset.clone(), placement.location.clone())) {
                    report.issues.push(format!(
                        "catalog {} has an unverified position {}",
                        entry.asset, placement.location
                    ));
                }
            }
        }
        drive.unmount();
        report.trace = drive.into_trace();
        Ok(report)
    }

    pub fn retire_plan(&self, id: &Id) -> Result<RetirePlan> {
        let info = self.media().info(id)?;
        if info.state() != VolumeState::Sealed {
            return Err(Error::Conflict(format!(
                "open volume {id} cannot be retired"
            )));
        }
        let catalog = self.catalog()?;
        let active = catalog.active_on(id);
        let active_bytes = active.iter().map(|entry| entry.length).sum();
        let active_assets = active.iter().map(|entry| entry.asset.clone()).collect();
        let outstanding = self
            .requests()?
            .into_iter()
            .filter(|request| !request.state.is_terminal() && request.ticket.location.volume == *id)
            .map(|request| request.id)
            .collect();
        let repairs = self
            .unfinished_repairs()?
            .into_iter()
            .filter(|plan| plan.source.location.volume == *id || plan.destination == *id)
            .map(|plan| plan.operation)
            .collect();
        Ok(RetirePlan {
            volume: id.clone(),
            active_assets,
            outstanding,
            active_bytes,
            repairs,
        })
    }

    pub fn retire_volume(&self, id: &Id) -> Result<RetirePlan> {
        let plan = self.retire_plan(id)?;
        if plan.can_retire() {
            if self.media().retired(id)? {
                return Ok(plan);
            }
            self.media().mark_retired(id)?;
        }
        Ok(plan)
    }

    pub fn rearchive(
        &self,
        operation: &Id,
        asset: &Asset,
        destination: &Id,
        fault: Fault,
    ) -> Result<Receipt> {
        let mut catalog = self.catalog()?;
        let entry = catalog.at_generation(asset)?;
        let plan_path = self.repair_plan_path(operation);
        if let Some(receipt) = self.repair_receipt_optional(operation)? {
            if receipt.source.asset != *asset || receipt.destination.location.volume != *destination
            {
                return Err(Error::Conflict(format!(
                    "repair {operation} has different original arguments"
                )));
            }
            fs::remove_if_exists(&plan_path)?;
            return Ok(receipt);
        }
        let plan = match journal::load_plan(&plan_path)? {
            Some(plan)
                if plan.operation == *operation
                    && plan.source.asset == *asset
                    && plan.destination == *destination =>
            {
                plan
            }
            Some(_) => {
                return Err(Error::Conflict(format!(
                    "repair {operation} has another pending intent"
                )));
            }
            None => {
                let source = entry.ticket();
                if let Some(owner) = self.repair_reservation(destination)? {
                    return Err(Error::Conflict(format!(
                        "repair volume {destination} is reserved by {owner}"
                    )));
                }
                if self
                    .unfinished_repairs()?
                    .iter()
                    .any(|plan| plan.source.asset == *asset)
                {
                    return Err(Error::Conflict(format!(
                        "{asset} already belongs to an unfinished repair"
                    )));
                }
                self.validate_repair_target(&source, destination)?;
                let plan = journal::Plan {
                    operation: operation.clone(),
                    source,
                    destination: destination.clone(),
                    tier: entry.tier,
                    archived_at: entry.archived_at,
                };
                journal::save_plan(&plan_path, &plan)?;
                plan
            }
        };
        let record = self.prepare_repair_copy(&plan, fault)?;
        let dest_ticket = ticket(&record);
        let read_back = self.read_position(&dest_ticket)?;
        if read_back.len() as u64 != plan.source.length {
            return Err(Error::Corrupt(
                "verified repair output has unexpected length".into(),
            ));
        }
        fault.check(Stop::RepairDestination)?;
        let changed = catalog.move_preferred(&plan.source, &record)?;
        if changed {
            self.store_catalog(&catalog)?;
        }
        fault.check(Stop::RepairPublish)?;
        let receipt = Receipt {
            operation: operation.clone(),
            source: plan.source,
            destination: dest_ticket,
            tier: plan.tier,
        };
        journal::save_receipt(&self.repair_receipt_path(operation), &receipt)?;
        fs::remove_if_exists(&plan_path)?;
        Ok(receipt)
    }

    pub fn repair_receipt(&self, operation: &Id) -> Result<Receipt> {
        self.repair_receipt_optional(operation)?
            .ok_or_else(|| Error::Missing(format!("repair receipt {operation}")))
    }

    fn repair_receipt_optional(&self, operation: &Id) -> Result<Option<Receipt>> {
        let receipt = journal::load_receipt(&self.repair_receipt_path(operation))?;
        if receipt
            .as_ref()
            .is_some_and(|receipt| receipt.operation != *operation)
        {
            return Err(Error::Corrupt(format!(
                "repair receipt identity differs for {operation}"
            )));
        }
        Ok(receipt)
    }

    pub(crate) fn repair_reservation(&self, volume: &Id) -> Result<Option<Id>> {
        Ok(self
            .unfinished_repairs()?
            .into_iter()
            .find(|plan| plan.destination == *volume)
            .map(|plan| plan.operation))
    }

    fn unfinished_repairs(&self) -> Result<Vec<journal::Plan>> {
        let repair_dir = self.state("repair");
        let names = std::fs::read_dir(&repair_dir)
            .map_err(|error| Error::io("list repair plans", &repair_dir, error))?;
        let mut result = Vec::new();
        for candidate in names {
            let candidate = candidate
                .map_err(|error| Error::io("read repair plan entry", &repair_dir, error))?;
            let name = candidate.file_name();
            let Some(id) = name.to_str().and_then(|name| name.strip_suffix(".plan.v1")) else {
                continue;
            };
            let id: Id = crate::wire::parsed(id, "repair plan file")?;
            let plan = journal::load_plan(&candidate.path())?
                .ok_or_else(|| Error::Corrupt(format!("repair plan {id} vanished")))?;
            if plan.operation != id {
                return Err(Error::Corrupt(format!(
                    "repair plan identity differs for {id}"
                )));
            }
            if self.repair_receipt_optional(&id)?.is_none() {
                result.push(plan);
            }
        }
        result.sort_by(|left, right| left.operation.cmp(&right.operation));
        Ok(result)
    }

    fn validate_repair_target(&self, source: &ReadTicket, destination: &Id) -> Result<()> {
        if source.location.volume == *destination || self.writer()?.as_ref() == Some(destination) {
            return Err(Error::Conflict(format!(
                "repair destination {destination} must be separate from source and writer"
            )));
        }
        let info = self.media().info(destination)?;
        if info.state() != VolumeState::Open
            || info.watermark.records != 0
            || info.extra_bytes() != 0
        {
            return Err(Error::Conflict(format!(
                "repair destination {destination} must be an empty open volume"
            )));
        }
        Ok(())
    }

    fn prepare_repair_copy(&self, plan: &journal::Plan, fault: Fault) -> Result<Record> {
        let media = self.media();
        let existing = media.records(&plan.destination)?;
        let record = match existing.as_slice() {
            [] => {
                let bytes = self.read_position(&plan.source)?;
                let item = NewRecord {
                    kind: RecordKind::Copy,
                    asset: plan.source.asset.clone(),
                    tier: plan.tier,
                    operation: plan.operation.clone(),
                    bytes: &bytes,
                    digest: plan.source.digest,
                    archived_at: plan.archived_at,
                };
                media
                    .append(&plan.destination, &[item], fault)?
                    .0
                    .pop()
                    .expect("wrote one record")
            }
            [existing]
                if existing.kind == RecordKind::Copy
                    && existing.operation == plan.operation
                    && existing.asset == plan.source.asset
                    && existing.digest == plan.source.digest
                    && existing.length == plan.source.length
                    && existing.tier == plan.tier
                    && existing.archived_at == plan.archived_at =>
            {
                existing.clone()
            }
            _ => {
                return Err(Error::Conflict(format!(
                    "repair target {} has unexpected records",
                    plan.destination
                )));
            }
        };
        let (sealed, _) = media.seal(&plan.destination, fault)?;
        if sealed.as_slice() != [record.clone()] {
            return Err(Error::Corrupt(
                "sealed repair did not match its verified copy".into(),
            ));
        }
        Ok(record)
    }

    fn read_position(&self, ticket: &ReadTicket) -> Result<Vec<u8>> {
        let mut drive = Drive::new(self.config().drive.clone());
        drive.mount(&self.media(), &ticket.location.volume)?;
        drive.read(ticket)
    }

    fn repair_plan_path(&self, operation: &Id) -> std::path::PathBuf {
        self.path()
            .join("repair")
            .join(format!("{operation}.plan.v1"))
    }

    fn repair_receipt_path(&self, operation: &Id) -> std::path::PathBuf {
        self.path()
            .join("repair")
            .join(format!("{operation}.receipt.v1"))
    }
}

fn ticket(record: &Record) -> ReadTicket {
    ReadTicket {
        asset: record.asset.clone(),
        length: record.length,
        digest: record.digest,
        location: record.location.clone(),
    }
}
