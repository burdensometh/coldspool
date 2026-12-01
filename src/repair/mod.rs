mod audit;
mod journal;

use crate::volume::{
    Drive, NewRecord, ReadTicket, Record, RecordKind, TailSummary, Trace, VolumeInfo, VolumeState,
};
use crate::{Asset, Error, Fault, Id, Result, Spool, Stop, fs};
use std::collections::BTreeSet;

pub use audit::{Audit, Finding, FindingKind, Severity};
pub use journal::{Cancellation, Receipt};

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
    pub cancelled_repairs: Vec<Id>,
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
            cancelled_repairs: Vec::new(),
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
        report.cancelled_repairs = self
            .repair_cancellations()?
            .into_iter()
            .map(|item| item.operation)
            .collect();
        Ok(report)
    }

    pub fn trim_volume(&self, id: &Id) -> Result<u64> {
        self.media().trim_uncommitted(id)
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
        let cancel_path = self.repair_cancel_path(operation);
        if let Some(cancellation) = journal::load_cancellation(&cancel_path)? {
            if cancellation.source.asset != *asset || cancellation.destination != *destination {
                return Err(Error::Conflict(format!(
                    "repair {operation} has different original arguments"
                )));
            }
            return Err(Error::Conflict(format!(
                "repair {operation} was cancelled and its destination is abandoned"
            )));
        }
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

    /// Undo a rearchive while its destination is sealed but still unpublished.
    ///
    /// The catalog decides whether the move is still reversible: once the
    /// destination location has been published, cancellation is refused even if
    /// the repair receipt has not been written yet. On success the source stays
    /// the preferred placement, scheduled retrievals keep their pinned tickets,
    /// the destination media bytes are retained and marked abandoned, and the
    /// repair plan is removed so its destination reservation is released.
    pub fn cancel_repair(&self, operation: &Id, fault: Fault) -> Result<Cancellation> {
        let cancel_path = self.repair_cancel_path(operation);
        if let Some(cancellation) = journal::load_cancellation(&cancel_path)? {
            if cancellation.operation != *operation {
                return Err(Error::Corrupt(format!(
                    "repair cancellation identity differs for {operation}"
                )));
            }
            // A stale plan left by an interrupted cancel is reconciled away, so
            // repeated cancels always return the same durable conclusion.
            fs::remove_if_exists(&self.repair_plan_path(operation))?;
            return Ok(cancellation);
        }
        if self.repair_receipt_optional(operation)?.is_some() {
            return Err(Error::Conflict(format!(
                "repair {operation} already completed and cannot be cancelled"
            )));
        }
        let plan_path = self.repair_plan_path(operation);
        let plan = journal::load_plan(&plan_path)?
            .ok_or_else(|| Error::Missing(format!("unfinished repair plan {operation}")))?;
        if plan.operation != *operation {
            return Err(Error::Corrupt(format!(
                "repair plan identity differs for {operation}"
            )));
        }
        let catalog = self.catalog()?;
        if catalog.move_published(&plan.source.asset, operation)? {
            return Err(Error::Conflict(format!(
                "repair {operation} already published its destination and cannot be cancelled"
            )));
        }
        let entry = catalog.at_generation(&plan.source.asset)?;
        if entry.ticket() != plan.source {
            return Err(Error::Conflict(format!(
                "preferred location changed for {} since repair {operation} started",
                plan.source.asset
            )));
        }

        let records = self.media().records(&plan.destination)?;
        let abandoned = match records.as_slice() {
            [] => None,
            [record]
                if record.kind == RecordKind::Copy
                    && record.operation == plan.operation
                    && record.asset == plan.source.asset
                    && record.digest == plan.source.digest
                    && record.length == plan.source.length =>
            {
                Some(ticket(record))
            }
            _ => {
                return Err(Error::Conflict(format!(
                    "repair destination {} holds unexpected records",
                    plan.destination
                )));
            }
        };
        let cancellation = Cancellation {
            operation: operation.clone(),
            source: plan.source.clone(),
            destination: plan.destination.clone(),
            tier: plan.tier,
            abandoned,
        };
        // The durable conclusion lands before the reservation is released, so a
        // crash between the two simply replays into the same cancellation.
        journal::save_cancellation(&cancel_path, &cancellation)?;
        fault.check(Stop::RepairCancel)?;
        fs::remove_if_exists(&plan_path)?;
        Ok(cancellation)
    }

    pub fn repair_cancellation(&self, operation: &Id) -> Result<Cancellation> {
        let cancellation = journal::load_cancellation(&self.repair_cancel_path(operation))?
            .ok_or_else(|| Error::Missing(format!("repair cancellation {operation}")))?;
        if cancellation.operation != *operation {
            return Err(Error::Corrupt(format!(
                "repair cancellation identity differs for {operation}"
            )));
        }
        Ok(cancellation)
    }

    /// Volumes whose repair was cancelled and whose sealed copy must never be
    /// republished by another operation.
    pub(crate) fn cancelled_destinations(&self) -> Result<BTreeSet<Id>> {
        Ok(self
            .repair_cancellations()?
            .into_iter()
            .map(|cancellation| cancellation.destination)
            .collect())
    }

    /// Every durable cancellation conclusion, ordered by operation id.
    pub fn repair_cancellations(&self) -> Result<Vec<Cancellation>> {
        let repair_dir = self.state("repair");
        let names = std::fs::read_dir(&repair_dir)
            .map_err(|error| Error::io("list repair cancellations", &repair_dir, error))?;
        let mut result = Vec::new();
        for candidate in names {
            let candidate =
                candidate.map_err(|error| Error::io("read repair entry", &repair_dir, error))?;
            let name = candidate.file_name();
            let Some(id) = name
                .to_str()
                .and_then(|name| name.strip_suffix(".cancel.v1"))
            else {
                continue;
            };
            let id: Id = crate::wire::parsed(id, "repair cancellation file")?;
            let cancellation = journal::load_cancellation(&candidate.path())?
                .ok_or_else(|| Error::Corrupt(format!("repair cancellation {id} vanished")))?;
            if cancellation.operation != id {
                return Err(Error::Corrupt(format!(
                    "repair cancellation identity differs for {id}"
                )));
            }
            result.push(cancellation);
        }
        result.sort_by(|left, right| left.operation.cmp(&right.operation));
        Ok(result)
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
            if self.repair_receipt_optional(&id)?.is_some()
                || journal::load_cancellation(&self.repair_cancel_path(&id))?.is_some()
            {
                continue;
            }
            result.push(plan);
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
        if self.cancelled_destinations()?.contains(destination) {
            return Err(Error::Conflict(format!(
                "repair destination {destination} was abandoned by a cancelled repair"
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

    fn repair_cancel_path(&self, operation: &Id) -> std::path::PathBuf {
        self.path()
            .join("repair")
            .join(format!("{operation}.cancel.v1"))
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
