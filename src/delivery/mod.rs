mod import;
mod journal;
mod reconcile;

use crate::{Error, Fault, Id, Result, Spool, Stop, fs, staging::Delivered};
pub use journal::{DeliveryRecord, Origin};
pub use reconcile::{DeliveryFinding, FindingKind, ReconcileReport};

use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportReport {
    /// Legacy receipts assigned a journal position during this invocation.
    pub imported: usize,
    /// Legacy receipts that already occupied a position from an earlier run.
    pub already: usize,
    /// Legacy receipts that could not be parsed and therefore were not imported.
    pub unreadable: Vec<Id>,
    /// Confirmed legacy receipts still pending after this invocation.
    pub remaining: usize,
    pub complete: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryStatus {
    pub next_position: u64,
    pub records: usize,
    pub legacy_imported: usize,
    pub import_complete: bool,
    pub legacy_pending: usize,
}

impl Spool {
    fn deliveries_dir(&self) -> std::path::PathBuf {
        self.path().join("deliveries")
    }

    fn journal_path(&self) -> std::path::PathBuf {
        journal::journal_path(self.path())
    }

    /// Load the journal, repairing a single interrupted append by truncating its tail.
    fn load_journal_repair(&self) -> Result<journal::LoadedJournal> {
        let path = self.journal_path();
        match journal::load(&path) {
            Ok(loaded) => Ok(loaded),
            Err(error @ Error::Corrupt(_)) => {
                // A torn final row is recoverable only when the file has a validated prefix.
                let prefix = journal::load_prefix_len(&path)?;
                journal::truncate_tail(&path, prefix)?;
                let repaired = journal::load(&path)?;
                if repaired.confirmed_len != prefix {
                    return Err(error);
                }
                Ok(repaired)
            }
            Err(error) => Err(error),
        }
    }

    /// Import every confirmed v1 delivery receipt exactly once, assigning dense positions.
    ///
    /// Resumable: the durable import boundary names the requests already placed, so an
    /// interrupted run continues at the next unimported receipt without renumbering.
    pub fn import_legacy_deliveries(&self, fault: Fault) -> Result<ImportReport> {
        fs::dir(&self.deliveries_dir())?;
        let mut state = import::ImportState::load(self)?;
        let mut loaded = self.load_journal_repair()?;
        let legacy = import::scan(self)?;

        let mut report = ImportReport {
            imported: 0,
            already: 0,
            unreadable: Vec::new(),
            remaining: 0,
            complete: false,
        };

        // Defend against a boundary whose journal row is missing.
        let journaled: BTreeSet<Id> = loaded
            .records
            .iter()
            .map(|record| record.request.clone())
            .collect();
        for request in &state.imported {
            if !journaled.contains(request) {
                return Err(Error::Corrupt(format!(
                    "import boundary claims {request} but the journal has no record"
                )));
            }
        }

        for candidate in &legacy {
            fault.check(Stop::ImportRow)?;
            if state.imported.contains(&candidate.request) {
                report.already += 1;
                continue;
            }
            let Some(receipt) =
                self.read_legacy(&candidate.path, &candidate.request, &mut report)?
            else {
                continue;
            };
            if journal::find_request(&loaded.records, &candidate.request).is_some() {
                // Journal has it but the boundary does not: reconcile the boundary.
                state.imported.insert(candidate.request.clone());
                state.save(self)?;
                report.already += 1;
                continue;
            }
            let position = journal::next_position(&loaded.records)?;
            let record = journal::build_record(position, Origin::Legacy, &receipt);
            journal::append(&self.journal_path(), &record)?;
            fault.check(Stop::ImportRow)?;
            loaded.records.push(record);

            state.imported.insert(candidate.request.clone());
            state.save(self)?;
            fault.check(Stop::ImportState)?;
            report.imported += 1;
        }

        report.remaining = legacy
            .iter()
            .filter(|candidate| !state.imported.contains(&candidate.request))
            .count();
        // The boundary is complete once every importable confirmed receipt has a position;
        // structurally unreadable receipts never block new deliveries.
        state.complete = report.remaining == 0;
        report.complete = state.complete && report.unreadable.is_empty();
        state.save(self)?;
        Ok(report)
    }

    fn read_legacy(
        &self,
        path: &std::path::Path,
        request: &Id,
        report: &mut ImportReport,
    ) -> Result<Option<Delivered>> {
        match import::read(path) {
            Ok(Some(receipt)) if receipt.request == *request => Ok(Some(receipt)),
            Ok(Some(_)) | Err(Error::Corrupt(_)) => {
                report.unreadable.push(request.clone());
                Ok(None)
            }
            Ok(None) => {
                report.unreadable.push(request.clone());
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Record a freshly completed delivery in the shared log. Idempotent on request id.
    ///
    /// Pending legacy receipts are drained first (tagged as legacy origins) so historical
    /// deliveries keep the lower, stable positions. An interrupted append is repaired.
    pub(crate) fn record_delivery(
        &self,
        delivered: &Delivered,
        fault: Fault,
    ) -> Result<DeliveryRecord> {
        fs::dir(&self.deliveries_dir())?;
        let mut state = import::ImportState::load(self)?;
        let mut loaded = self.load_journal_repair()?;

        // Reconcile the boundary with every journal row backed by a confirmed v1 receipt.
        // The boundary tracks "this legacy receipt has a position", regardless of whether
        // the row was appended by an explicit import or by inline delivery journaling.
        let legacy_on_disk: BTreeSet<Id> = import::scan(self)?
            .into_iter()
            .map(|item| item.request)
            .collect();
        let mut boundary_changed = false;
        for record in &loaded.records {
            if legacy_on_disk.contains(&record.request)
                && state.imported.insert(record.request.clone())
            {
                boundary_changed = true;
            }
        }
        if boundary_changed {
            state.save(self)?;
        }

        // Drain every confirmed legacy receipt not yet placed, preserving queue order.
        // The request currently being published wrote its v1 receipt moments ago and must
        // not be absorbed as a legacy row ahead of its own native record.
        for candidate in import::scan(self)? {
            if candidate.request == delivered.request || state.imported.contains(&candidate.request)
            {
                continue;
            }
            if journal::find_request(&loaded.records, &candidate.request).is_some() {
                state.imported.insert(candidate.request.clone());
                state.save(self)?;
                continue;
            }
            let receipt = match import::read(&candidate.path)? {
                Some(receipt) if receipt.request == candidate.request => receipt,
                // A structurally bad legacy receipt never blocks a live delivery; it is
                // surfaced separately by `reconcile_deliveries`.
                _ => continue,
            };
            let position = journal::next_position(&loaded.records)?;
            let record = journal::build_record(position, Origin::Legacy, &receipt);
            journal::append(&self.journal_path(), &record)?;
            fault.check(Stop::ImportRow)?;
            loaded.records.push(record);
            state.imported.insert(candidate.request.clone());
            state.save(self)?;
            fault.check(Stop::ImportState)?;
        }
        if !state.complete {
            state.complete = true;
            state.save(self)?;
        }

        if let Some(existing) = journal::find_request(&loaded.records, &delivered.request) {
            let expected = journal::build_record(existing.position, existing.origin, delivered);
            if &expected != existing {
                return Err(Error::Corrupt(format!(
                    "delivery record for {} differs from the confirmed receipt",
                    delivered.request
                )));
            }
            return Ok(existing.clone());
        }
        let position = journal::next_position(&loaded.records)?;
        let record = journal::build_record(position, Origin::Native, delivered);
        journal::append(&self.journal_path(), &record)?;
        fault.check(Stop::DeliveryJournal)?;
        Ok(record)
    }

    /// Read-only incremental replay: records whose position is strictly after `after`.
    ///
    /// Never writes a file or performs a delivery; callers reread from any saved position.
    pub fn replay_deliveries(&self, after: u64) -> Result<Vec<DeliveryRecord>> {
        let loaded = self.load_journal_repair()?;
        Ok(loaded
            .records
            .into_iter()
            .filter(|record| record.position > after)
            .collect())
    }

    /// Read one record by its stable position.
    pub fn delivery_at(&self, position: u64) -> Result<DeliveryRecord> {
        let loaded = self.load_journal_repair()?;
        Ok(journal::record_at(&loaded.records, position)?.clone())
    }

    /// All delivery records in position order.
    pub fn delivery_records(&self) -> Result<Vec<DeliveryRecord>> {
        Ok(self.load_journal_repair()?.records)
    }

    /// The next position that would be assigned, plus migration progress.
    pub fn delivery_status(&self) -> Result<DeliveryStatus> {
        let state = import::ImportState::load(self)?;
        let loaded = self.load_journal_repair()?;
        let journaled: BTreeSet<Id> = loaded
            .records
            .iter()
            .map(|record| record.request.clone())
            .collect();
        // A legacy receipt is pending only if it has neither a boundary entry nor a journal
        // row; a row already durable is merely awaiting boundary reconciliation.
        let legacy_pending = import::scan(self)?
            .into_iter()
            .filter(|candidate| {
                !state.imported.contains(&candidate.request)
                    && !journaled.contains(&candidate.request)
            })
            .count();
        Ok(DeliveryStatus {
            next_position: journal::next_position(&loaded.records)?,
            records: loaded.records.len(),
            legacy_imported: state.imported.len(),
            import_complete: state.complete,
            legacy_pending,
        })
    }
}
