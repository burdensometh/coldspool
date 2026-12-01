use crate::{
    Error, Id, Result, Spool,
    catalog::Catalog,
    retrieve::State,
    staging::PublicationState,
    volume::{Location, VolumeState},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Recoverable,
    Inconsistent,
}

impl fmt::Display for Severity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Recoverable => "recoverable",
            Self::Inconsistent => "inconsistent",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FindingKind {
    VolumeUnreadable,
    OpenTail,
    UnpublishedSealedRecords,
    PlacementMismatch,
    PreferredVolumeOffline,
    UntrackedStage,
    StageAwaitingQueue,
    StageMissing,
    DeliveryPending,
    DeliveryAwaitingQueue,
    DeliveryMissing,
    UnexpectedPublication,
    InvalidPublication,
    RepairPending,
    RepairCancelled,
    UnownedDestination,
}

impl fmt::Display for FindingKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::VolumeUnreadable => "volume-unreadable",
            Self::OpenTail => "open-tail",
            Self::UnpublishedSealedRecords => "unpublished-sealed-records",
            Self::PlacementMismatch => "placement-mismatch",
            Self::PreferredVolumeOffline => "preferred-volume-offline",
            Self::UntrackedStage => "untracked-stage",
            Self::StageAwaitingQueue => "stage-awaiting-queue",
            Self::StageMissing => "stage-missing",
            Self::DeliveryPending => "delivery-pending",
            Self::DeliveryAwaitingQueue => "delivery-awaiting-queue",
            Self::DeliveryMissing => "delivery-missing",
            Self::UnexpectedPublication => "unexpected-publication",
            Self::InvalidPublication => "invalid-publication",
            Self::RepairPending => "repair-pending",
            Self::RepairCancelled => "repair-cancelled",
            Self::UnownedDestination => "unowned-destination",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Finding {
    pub severity: Severity,
    pub kind: FindingKind,
    pub subject: Id,
    pub detail: String,
}

#[derive(Debug, Default)]
pub struct Audit {
    pub volumes: usize,
    pub placements: usize,
    pub requests: usize,
    pub unfinished_repairs: usize,
    pub cancelled_repairs: usize,
    pub findings: Vec<Finding>,
}

impl Audit {
    pub fn inconsistent(&self) -> usize {
        self.findings
            .iter()
            .filter(|finding| finding.severity == Severity::Inconsistent)
            .count()
    }

    fn add(
        &mut self,
        severity: Severity,
        kind: FindingKind,
        subject: &Id,
        detail: impl Into<String>,
    ) {
        self.findings.push(Finding {
            severity,
            kind,
            subject: subject.clone(),
            detail: detail.into(),
        });
    }
}

struct Evidence {
    online: bool,
    known_placements: BTreeSet<Location>,
}

impl Spool {
    /// Correlate durable state after reopening. This reads media geometry and published staging
    /// or delivery bytes, and does not alter any pointers or advance pending operations.
    pub fn audit_archive(&self) -> Result<Audit> {
        let mut report = Audit::default();
        let catalog = self.catalog()?;
        let cancelled = self.cancelled_destinations()?;
        let volumes = self.audit_volume_evidence(&catalog, &cancelled, &mut report)?;
        for entry in catalog.entries() {
            for placement in entry.placements() {
                report.placements += 1;
                let location = &placement.location;
                let evidence = volumes.get(&location.volume);
                if evidence.is_none_or(|evidence| !evidence.known_placements.contains(location)) {
                    report.add(
                        Severity::Inconsistent,
                        FindingKind::PlacementMismatch,
                        &entry.asset.key,
                        format!("{} does not match sealed media at {location}", entry.asset),
                    );
                } else if placement == entry.preferred()
                    && evidence.is_some_and(|value| !value.online)
                {
                    report.add(
                        Severity::Inconsistent,
                        FindingKind::PreferredVolumeOffline,
                        &entry.asset.key,
                        format!("{} refers to retired media at {location}", entry.asset),
                    );
                }
            }
        }

        let requests = self.requests()?;
        let destinations: BTreeSet<_> = requests
            .iter()
            .map(|request| &request.destination)
            .collect();
        for destination in self.delivered_labels()? {
            if !destinations.contains(&destination) {
                report.add(
                    Severity::Inconsistent,
                    FindingKind::UnownedDestination,
                    &destination,
                    "delivered filename has no corresponding request",
                );
            }
        }
        for request in requests {
            report.requests += 1;
            if let Err(error) = catalog
                .at_generation(&request.ticket.asset)
                .and_then(|entry| {
                    let expected = entry.ticket_at(&request.ticket.location)?;
                    if expected != request.ticket {
                        return Err(Error::Corrupt(format!(
                            "ticket differs for {}",
                            request.ticket.asset
                        )));
                    }
                    Ok(())
                })
            {
                report.add(
                    Severity::Inconsistent,
                    FindingKind::PlacementMismatch,
                    &request.id,
                    error.to_string(),
                );
            }
            if !request.state.is_terminal()
                && volumes
                    .get(&request.ticket.location.volume)
                    .is_none_or(|evidence| !evidence.online)
            {
                report.add(
                    Severity::Inconsistent,
                    FindingKind::PreferredVolumeOffline,
                    &request.id,
                    format!(
                        "request pins unavailable media at {}",
                        request.ticket.location
                    ),
                );
            }
            let publication =
                self.inspect_publication(&request.id, &request.destination, &request.ticket);
            match publication {
                Ok(publication) => {
                    audit_publication(&mut report, &request.id, &request.state, publication)
                }
                Err(error) => report.add(
                    Severity::Inconsistent,
                    FindingKind::InvalidPublication,
                    &request.id,
                    error.to_string(),
                ),
            }
        }

        for plan in self.unfinished_repairs()? {
            report.unfinished_repairs += 1;
            report.add(
                Severity::Recoverable,
                FindingKind::RepairPending,
                &plan.operation,
                format!("{} -> {}", plan.source.location, plan.destination),
            );
        }
        let cancelled_ids = self.repair_cancellations()?;
        for id in &cancelled_ids {
            report.cancelled_repairs += 1;
            let detail = match &id.abandoned {
                Some(ticket) => format!(
                    "{} source {} retained, abandoned copy at {}",
                    id.operation, id.source.location, ticket.location
                ),
                None => format!(
                    "{} source {} retained, destination {} never held bytes",
                    id.operation, id.source.location, id.destination
                ),
            };
            report.add(
                Severity::Recoverable,
                FindingKind::RepairCancelled,
                &id.operation,
                detail,
            );
        }
        if !cancelled.is_empty() {
            let records_by_volume = Self::abandoned_volume_records(self, &cancelled, &catalog)?;
            for (volume, count) in records_by_volume {
                if count != 0 {
                    report.add(
                        Severity::Recoverable,
                        FindingKind::UnpublishedSealedRecords,
                        &volume,
                        format!(
                            "{count} sealed records on cancelled repair destination {volume} are abandoned"
                        ),
                    );
                }
            }
        }
        Ok(report)
    }

    fn abandoned_volume_records(
        &self,
        cancelled: &BTreeSet<Id>,
        catalog: &Catalog,
    ) -> Result<BTreeMap<Id, usize>> {
        let media = self.media();
        let mut counts = BTreeMap::new();
        for volume in cancelled {
            let info = match media.info(volume) {
                Ok(info) => info,
                Err(_) => continue,
            };
            if info.state() != VolumeState::Sealed {
                continue;
            }
            let count = match media.records(volume) {
                Ok(records) => records
                    .into_iter()
                    .filter(|record| !catalog.contains_record(record))
                    .count(),
                Err(_) => continue,
            };
            counts.insert(volume.clone(), count);
        }
        Ok(counts)
    }

    fn audit_volume_evidence(
        &self,
        catalog: &Catalog,
        cancelled: &BTreeSet<Id>,
        report: &mut Audit,
    ) -> Result<BTreeMap<Id, Evidence>> {
        let media = self.media();
        let mut volumes = BTreeMap::new();
        for id in media.volume_ids()? {
            report.volumes += 1;
            let loaded = (|| Ok((media.info(&id)?, media.records(&id)?, media.retired(&id)?)))();
            let (info, records, retired) = match loaded {
                Ok(state) => state,
                Err(error) => {
                    let error: Error = error;
                    report.add(
                        Severity::Inconsistent,
                        FindingKind::VolumeUnreadable,
                        &id,
                        error.to_string(),
                    );
                    continue;
                }
            };
            if info.extra_bytes() != 0 {
                report.add(
                    Severity::Recoverable,
                    FindingKind::OpenTail,
                    &id,
                    format!(
                        "{} bytes beyond committed end {}",
                        info.extra_bytes(),
                        info.watermark.committed_end()
                    ),
                );
            }
            let mut known_placements = BTreeSet::new();
            if info.state() == VolumeState::Sealed {
                let mut unpublished = 0;
                for record in records {
                    if catalog.contains_record(&record) {
                        known_placements.insert(record.location);
                    } else if !cancelled.contains(&id) {
                        unpublished += 1;
                    }
                }
                if unpublished != 0 {
                    report.add(
                        Severity::Recoverable,
                        FindingKind::UnpublishedSealedRecords,
                        &id,
                        format!("{unpublished} sealed records await catalog publication"),
                    );
                }
            }
            volumes.insert(
                id,
                Evidence {
                    online: !retired,
                    known_placements,
                },
            );
        }
        Ok(volumes)
    }
}

fn audit_publication(report: &mut Audit, id: &Id, state: &State, publication: PublicationState) {
    use FindingKind::*;
    use Severity::*;

    if (publication.delivered_bytes || publication.delivery_temp)
        && !publication.delivery_intent
        && !publication.delivery_receipt
    {
        report.add(
            Inconsistent,
            UnexpectedPublication,
            id,
            "destination or temporary file has no publication record",
        );
    }
    match state {
        State::Pending | State::Failed(_)
            if publication.delivery_receipt || publication.delivery_intent =>
        {
            report.add(
                Inconsistent,
                UnexpectedPublication,
                id,
                "delivery started on a request awaiting staging",
            );
        }
        State::Pending | State::Failed(_) if publication.stage_receipt => {
            report.add(
                Recoverable,
                StageAwaitingQueue,
                id,
                "staged bytes and receipt precede the queue transition",
            );
        }
        State::Pending | State::Failed(_) if publication.staged_bytes => {
            report.add(
                Recoverable,
                UntrackedStage,
                id,
                "temporary staged bytes precede their receipt",
            );
        }
        State::Staged if publication.delivery_receipt => {
            report.add(
                Recoverable,
                DeliveryAwaitingQueue,
                id,
                "durable delivery precedes the queue transition",
            );
        }
        State::Staged if !publication.stage_receipt => {
            report.add(
                Inconsistent,
                StageMissing,
                id,
                "queue reports staged without a staged receipt",
            );
        }
        State::Staged if publication.delivery_intent => {
            let detail = if publication.delivered_bytes {
                "published file awaits its durable receipt"
            } else if publication.delivery_temp {
                "temporary delivery awaits publication"
            } else {
                "delivery intent awaits a temporary file"
            };
            report.add(Recoverable, DeliveryPending, id, detail);
        }
        State::Delivered if !publication.delivery_receipt => {
            report.add(
                Inconsistent,
                DeliveryMissing,
                id,
                "queue reports delivered without its receipt",
            );
        }
        State::Cancelled if publication.delivery_intent || publication.delivery_receipt => {
            report.add(
                Inconsistent,
                UnexpectedPublication,
                id,
                "cancelled request has a delivery intent or receipt",
            );
        }
        _ => {}
    }
}
