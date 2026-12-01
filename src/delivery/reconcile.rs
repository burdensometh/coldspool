use crate::{Id, Result, Spool, staging::Delivered};
use std::{collections::BTreeSet, fmt, fmt::Write};

use super::import;
use super::journal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FindingKind {
    /// Legacy v1 receipt cannot be parsed or checksum-verified.
    LegacyUnreadable,
    /// No delivery journal entry exists for a confirmed legacy receipt.
    LegacyNotImported,
    /// The journal entry for a request differs from its confirmed v1 receipt.
    LegacyJournalMismatch,
    /// The receipt's generation or media placement is absent from the catalog.
    CatalogMismatch,
    /// The catalog is fine but the delivered file bytes no longer match the ticket.
    ArtifactMismatch,
    /// A delivered filename has no receipt backing it.
    UnownedDestination,
    /// The journal itself cannot be read.
    JournalUnreadable,
}

impl fmt::Display for FindingKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::LegacyUnreadable => "legacy-unreadable",
            Self::LegacyNotImported => "legacy-not-imported",
            Self::LegacyJournalMismatch => "legacy-journal-mismatch",
            Self::CatalogMismatch => "catalog-mismatch",
            Self::ArtifactMismatch => "artifact-mismatch",
            Self::UnownedDestination => "unowned-destination",
            Self::JournalUnreadable => "journal-unreadable",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryFinding {
    pub kind: FindingKind,
    pub subject: Id,
    pub detail: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    pub legacy_receipts: usize,
    pub journal_records: usize,
    pub findings: Vec<DeliveryFinding>,
}

impl ReconcileReport {
    pub fn inconsistent(&self) -> usize {
        self.findings.len()
    }

    fn add(&mut self, kind: FindingKind, subject: &Id, detail: impl Into<String>) {
        self.findings.push(DeliveryFinding {
            kind,
            subject: subject.clone(),
            detail: detail.into(),
        });
    }
}

impl Spool {
    /// Offline reconciliation of every confirmed delivery against catalog and final bytes.
    ///
    /// Read-only with respect to journal, receipts, catalog and delivered files. The report
    /// is additionally persisted under `deliveries/reconcile.v2`.
    pub fn reconcile_deliveries(&self) -> Result<ReconcileReport> {
        let mut report = ReconcileReport::default();
        let catalog = self.catalog()?;

        let loaded = match journal::load(&journal::journal_path(self.path())) {
            Ok(loaded) => loaded,
            Err(error) => {
                report.add(
                    FindingKind::JournalUnreadable,
                    &Id::new("journal").expect("valid identifier"),
                    error.to_string(),
                );
                return self.finish_reconcile(report);
            }
        };
        report.journal_records = loaded.records.len();

        // Every confirmed legacy receipt: parseability, import status and identity.
        for legacy in import::scan(self)? {
            report.legacy_receipts += 1;
            let receipt = match import::read(&legacy.path) {
                Ok(Some(receipt)) if receipt.request == legacy.request => receipt,
                Ok(Some(_)) => {
                    report.add(
                        FindingKind::LegacyUnreadable,
                        &legacy.request,
                        "receipt file name and embedded request id differ",
                    );
                    continue;
                }
                Ok(None) => {
                    report.add(
                        FindingKind::LegacyUnreadable,
                        &legacy.request,
                        "legacy receipt is empty or unreadable",
                    );
                    continue;
                }
                Err(crate::Error::Corrupt(detail)) => {
                    report.add(FindingKind::LegacyUnreadable, &legacy.request, detail);
                    continue;
                }
                Err(error) => return Err(error),
            };
            match journal::find_request(&loaded.records, &legacy.request) {
                None => report.add(
                    FindingKind::LegacyNotImported,
                    &legacy.request,
                    "confirmed v1 receipt has no delivery journal position",
                ),
                Some(record) => {
                    let expected = journal::build_record(record.position, record.origin, &receipt);
                    if &expected != record {
                        report.add(
                            FindingKind::LegacyJournalMismatch,
                            &legacy.request,
                            "journal record differs from the confirmed v1 receipt",
                        );
                    }
                }
            }
        }

        // Every journal record: catalog generation/placement and final delivered bytes.
        for record in &loaded.records {
            let delivered = Delivered {
                request: record.request.clone(),
                destination: record.destination.clone(),
                ticket: record.ticket.clone(),
            };
            self.check_receipt(&catalog, &delivered, &mut report, &record.request)?;
        }

        // Delivered files must be claimed by at least one journal record.
        let claimed: BTreeSet<Id> = loaded
            .records
            .iter()
            .map(|record| record.destination.clone())
            .collect();
        for label in self.delivered_labels()? {
            if !claimed.contains(&label) {
                report.add(
                    FindingKind::UnownedDestination,
                    &label,
                    "delivered file is not referenced by any delivery record",
                );
            }
        }

        self.finish_reconcile(report)
    }

    fn check_receipt(
        &self,
        catalog: &crate::catalog::Catalog,
        receipt: &Delivered,
        report: &mut ReconcileReport,
        subject: &Id,
    ) -> Result<()> {
        let catalog_ok = catalog
            .at_generation(&receipt.ticket.asset)
            .and_then(|entry| entry.ticket_at(&receipt.ticket.location))
            .is_ok_and(|ticket| ticket == receipt.ticket);
        if !catalog_ok {
            report.add(
                FindingKind::CatalogMismatch,
                subject,
                format!(
                    "{} at {} is not the archived generation placement",
                    receipt.ticket.asset, receipt.ticket.location
                ),
            );
        }
        let path = self.delivery_path(&receipt.destination);
        match crate::staging::check_file(&path, &receipt.ticket) {
            Ok(true) => {}
            Ok(false) => report.add(
                FindingKind::ArtifactMismatch,
                subject,
                format!(
                    "delivered file {} does not match receipt digest and length",
                    path.display()
                ),
            ),
            Err(error) => report.add(
                FindingKind::ArtifactMismatch,
                subject,
                format!("cannot verify {}: {error}", path.display()),
            ),
        }
        Ok(())
    }

    fn finish_reconcile(&self, mut report: ReconcileReport) -> Result<ReconcileReport> {
        report.findings.sort_by(|left, right| {
            left.subject
                .cmp(&right.subject)
                .then_with(|| left.kind.to_string().cmp(&right.kind.to_string()))
        });
        self.store_reconcile(&report)?;
        Ok(report)
    }

    fn store_reconcile(&self, report: &ReconcileReport) -> Result<()> {
        let directory = self.path().join("deliveries");
        crate::fs::dir(&directory)?;
        let mut body = String::new();
        for finding in &report.findings {
            let detail = finding.detail.replace(['\t', '\r', '\n'], " ");
            writeln!(body, "F\t{}\t{}\t{detail}", finding.kind, finding.subject)
                .expect("string write");
        }
        crate::wire::store(
            &directory.join("reconcile.v2"),
            "COLD-SPOOL-DELIVERY-RECONCILE-V2",
            &body,
        )
    }
}
