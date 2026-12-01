mod receipts;

use crate::{
    Digest, Error, Fault, Id, Result, Spool, Stop, fs,
    retrieve::ByteRange,
    volume::ReadTicket,
};
pub use receipts::{Delivered, RangeDelivered, RangeStaged, Staged};
use std::{
    io,
    path::{Path, PathBuf},
};

struct Files {
    staged: PathBuf,
    stage_receipt: PathBuf,
    delivered: PathBuf,
    delivery_temp: PathBuf,
    delivery_intent: PathBuf,
    delivery_receipt: PathBuf,
    range_stage_receipt: PathBuf,
    range_delivery_intent: PathBuf,
    range_delivery_receipt: PathBuf,
}

pub(crate) struct PublicationState {
    pub(crate) staged_bytes: bool,
    pub(crate) stage_receipt: bool,
    pub(crate) delivery_intent: bool,
    pub(crate) delivery_receipt: bool,
    pub(crate) delivery_temp: bool,
    pub(crate) delivered_bytes: bool,
}

impl Files {
    fn new(spool: &Spool, request: &Id, destination: &Id) -> Self {
        Self {
            staged: spool.path().join("staging").join(format!("{request}.bin")),
            stage_receipt: spool.path().join("staging").join(format!("{request}.v1")),
            delivered: spool
                .path()
                .join("delivered")
                .join(format!("{destination}.bin")),
            delivery_temp: spool
                .path()
                .join("delivered")
                .join(format!(".{request}.incoming")),
            delivery_intent: spool
                .path()
                .join("receipts")
                .join(format!("{request}.intent.v1")),
            delivery_receipt: spool
                .path()
                .join("receipts")
                .join(format!("{request}.delivery.v1")),
            range_stage_receipt: spool
                .path()
                .join("staging")
                .join(format!("{request}.range.v1")),
            range_delivery_intent: spool
                .path()
                .join("receipts")
                .join(format!("{request}.range.intent.v1")),
            range_delivery_receipt: spool
                .path()
                .join("receipts")
                .join(format!("{request}.range.delivery.v1")),
        }
    }
}

impl Spool {
    pub(crate) fn inspect_publication(
        &self,
        request: &Id,
        destination: &Id,
        ticket: &ReadTicket,
    ) -> Result<PublicationState> {
        let files = Files::new(self, request, destination);
        let stage_receipt = self.staged(request, destination, ticket)?.is_some();
        let expected = Delivered {
            request: request.clone(),
            destination: destination.clone(),
            ticket: ticket.clone(),
        };
        let intent = receipts::load_intent(&files.delivery_intent)?;
        if let Some(intent) = &intent {
            require_expected(intent, &expected, "delivery intent", request)?;
        }
        let receipt = receipts::load_delivery(&files.delivery_receipt)?;
        let delivered_bytes = fs::exists(&files.delivered)?;
        if let Some(receipt) = &receipt {
            require_expected(receipt, &expected, "delivery receipt", request)?;
            self.check_destination(&files, receipt)?;
        } else if delivered_bytes && intent.is_some() {
            self.check_destination(&files, &expected)?;
        }
        Ok(PublicationState {
            staged_bytes: fs::exists(&files.staged)?,
            stage_receipt,
            delivery_intent: intent.is_some(),
            delivery_receipt: receipt.is_some(),
            delivery_temp: fs::exists(&files.delivery_temp)?,
            delivered_bytes,
        })
    }

    pub(crate) fn delivered_labels(&self) -> Result<Vec<Id>> {
        let parent = self.state("delivered");
        let entries = std::fs::read_dir(&parent)
            .map_err(|error| Error::io("list delivered names", &parent, error))?;
        let mut labels = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| Error::io("read delivered entry", &parent, error))?;
            let file_name = entry.file_name();
            if let Some(label) = file_name
                .to_str()
                .and_then(|name| name.strip_suffix(".bin"))
            {
                labels.push(crate::wire::parsed(label, "delivered file label")?);
            }
        }
        labels.sort();
        Ok(labels)
    }

    pub(crate) fn stage_bytes(
        &self,
        request: &Id,
        destination: &Id,
        ticket: &ReadTicket,
        bytes: &[u8],
        fault: Fault,
    ) -> Result<Staged> {
        let files = Files::new(self, request, destination);
        let expected = Staged {
            request: request.clone(),
            ticket: ticket.clone(),
        };
        if bytes.len() as u64 != ticket.length || Digest::of(bytes) != ticket.digest {
            return Err(Error::Corrupt(format!(
                "cannot stage unverified bytes for {request}"
            )));
        }
        if let Some(existing) = receipts::load_stage(&files.stage_receipt)? {
            require_expected(&existing, &expected, "staged receipt", request)?;
            if !fs::matches(&files.staged, ticket.digest, ticket.length)? {
                return Err(Error::Corrupt(format!(
                    "published stage for {request} failed integrity check"
                )));
            }
            return Ok(existing);
        }
        if !fs::matches(&files.staged, ticket.digest, ticket.length)? {
            fs::replace(&files.staged, bytes)?;
        }
        fault.check(Stop::StageBody)?;
        receipts::save_stage(&files.stage_receipt, &expected)?;
        fault.check(Stop::StageReceipt)?;
        Ok(expected)
    }

    pub(crate) fn staged(
        &self,
        request: &Id,
        destination: &Id,
        ticket: &ReadTicket,
    ) -> Result<Option<Staged>> {
        let files = Files::new(self, request, destination);
        let Some(receipt) = receipts::load_stage(&files.stage_receipt)? else {
            return Ok(None);
        };
        let expected = Staged {
            request: request.clone(),
            ticket: ticket.clone(),
        };
        require_expected(&receipt, &expected, "staged receipt", request)?;
        if !fs::matches(&files.staged, ticket.digest, ticket.length)? {
            return Err(Error::Corrupt(format!(
                "published stage for {request} failed integrity check"
            )));
        }
        Ok(Some(receipt))
    }

    /// Stage only the requested interval. The caller has already verified the complete source
    /// frame against `source`; here the interval bytes get their own length and digest check.
    pub(crate) fn stage_range_bytes(
        &self,
        request: &Id,
        destination: &Id,
        source: &ReadTicket,
        range: ByteRange,
        part: &[u8],
        fault: Fault,
    ) -> Result<(RangeStaged, Digest)> {
        range.check_bounds(source.length)?;
        let range_digest = Digest::of(part);
        let result = range.delivery_ticket(source, range_digest);
        if part.len() as u64 != result.length {
            return Err(Error::Corrupt(format!(
                "range slice for {request} does not match its interval"
            )));
        }
        let files = Files::new(self, request, destination);
        let expected = RangeStaged {
            request: request.clone(),
            source: source.clone(),
            range,
            result: result.clone(),
        };
        if let Some(existing) = receipts::load_range_stage(&files.range_stage_receipt)? {
            require_expected(&existing, &expected, "range staged receipt", request)?;
            if !fs::matches(&files.staged, result.digest, result.length)? {
                return Err(Error::Corrupt(format!(
                    "published range stage for {request} failed integrity check"
                )));
            }
            return Ok((existing, range_digest));
        }
        if !fs::matches(&files.staged, result.digest, result.length)? {
            fs::replace(&files.staged, part)?;
        }
        fault.check(Stop::StageBody)?;
        receipts::save_range_stage(&files.range_stage_receipt, &expected)?;
        fault.check(Stop::StageReceipt)?;
        Ok((expected, range_digest))
    }

    pub(crate) fn staged_range(
        &self,
        request: &Id,
        destination: &Id,
        source: &ReadTicket,
        range: ByteRange,
    ) -> Result<Option<(RangeStaged, Digest)>> {
        let files = Files::new(self, request, destination);
        let Some(receipt) = receipts::load_range_stage(&files.range_stage_receipt)? else {
            return Ok(None);
        };
        let expected = RangeStaged {
            request: request.clone(),
            source: source.clone(),
            range,
            result: range.delivery_ticket(source, receipt.result.digest),
        };
        require_expected(&receipt, &expected, "range staged receipt", request)?;
        receipts::check_range_integrity(&receipt)?;
        if !fs::matches(
            &files.staged,
            receipt.result.digest,
            receipt.result.length,
        )? {
            return Err(Error::Corrupt(format!(
                "published range stage for {request} failed integrity check"
            )));
        }
        let digest = receipt.result.digest;
        Ok(Some((receipt, digest)))
    }

    /// Publish only the requested interval to the destination, recording the source frame and the
    /// independently verified interval result on separate receipt lines.
    pub(crate) fn publish_range_delivery(
        &self,
        request: &Id,
        destination: &Id,
        source: &ReadTicket,
        range: ByteRange,
        fault: Fault,
    ) -> Result<RangeDelivered> {
        let files = Files::new(self, request, destination);
        let staged = receipts::load_range_stage(&files.range_stage_receipt)?
            .ok_or_else(|| Error::Conflict(format!("request {request} is not staged")))?;
        let expected = RangeDelivered {
            request: request.clone(),
            destination: destination.clone(),
            source: source.clone(),
            range,
            result: staged.result.clone(),
        };
        receipts::check_delivery_range_integrity(&expected)?;
        if let Some(receipt) = receipts::load_range_delivery(&files.range_delivery_receipt)? {
            require_expected(&receipt, &expected, "range delivery receipt", request)?;
            self.check_range_destination(&files, &receipt)?;
            fs::remove_if_exists(&files.range_delivery_intent)?;
            return Ok(receipt);
        }
        let intent = receipts::load_range_intent(&files.range_delivery_intent)?;
        if let Some(intent) = intent {
            require_expected(&intent, &expected, "range delivery intent", request)?;
        } else {
            if fs::exists(&files.delivered)? {
                return Err(Error::Conflict(format!(
                    "delivery destination {destination} already exists"
                )));
            }
            self.staged_range(request, destination, source, range)?
                .ok_or_else(|| Error::Conflict(format!("request {request} is not staged")))?;
            receipts::save_range_intent(&files.range_delivery_intent, &expected)?;
        }
        if fs::exists(&files.delivered)? {
            self.check_range_destination(&files, &expected)?;
        } else {
            self.staged_range(request, destination, source, range)?
                .ok_or_else(|| Error::Conflict(format!("request {request} is not staged")))?;
            copy_range_to_temp(&files, &expected.result)?;
            fault.check(Stop::DeliveryTemp)?;
            fs::rename(&files.delivery_temp, &files.delivered)?;
            fault.check(Stop::DeliveryRename)?;
        }
        receipts::save_range_delivery(&files.range_delivery_receipt, &expected)?;
        fault.check(Stop::DeliveryReceipt)?;
        fs::remove_if_exists(&files.range_delivery_intent)?;
        Ok(expected)
    }

    fn check_range_destination(&self, files: &Files, receipt: &RangeDelivered) -> Result<()> {
        if !fs::matches(
            &files.delivered,
            receipt.result.digest,
            receipt.result.length,
        )? {
            return Err(Error::Corrupt(format!(
                "published delivery {} no longer matches request {}",
                receipt.destination, receipt.request
            )));
        }
        Ok(())
    }

    pub fn range_delivery_receipt(&self, request: &Id) -> Result<RangeDelivered> {
        let path = self
            .path()
            .join("receipts")
            .join(format!("{request}.range.delivery.v1"));
        let receipt = receipts::load_range_delivery(&path)?
            .ok_or_else(|| Error::Missing(format!("range delivery receipt for {request}")))?;
        if receipt.request != *request {
            return Err(Error::Corrupt(format!(
                "range delivery receipt file has wrong request id for {request}"
            )));
        }
        Ok(receipt)
    }

    pub fn audit_range_delivery(&self, request: &Id) -> Result<RangeDelivered> {
        let receipt = self.range_delivery_receipt(request)?;
        let files = Files::new(self, request, &receipt.destination);
        let catalog = self.catalog()?;
        let archived = catalog.at_generation(&receipt.source.asset)?;
        if archived.ticket_at(&receipt.source.location)? != receipt.source {
            return Err(Error::Corrupt(format!(
                "range delivery {request} differs from the archived generation"
            )));
        }
        receipts::check_delivery_range_integrity(&receipt)?;
        self.check_range_destination(&files, &receipt)?;
        Ok(receipt)
    }

    pub(crate) fn has_range_delivery_intent(
        &self,
        request: &Id,
        destination: &Id,
    ) -> Result<bool> {
        let files = Files::new(self, request, destination);
        Ok(fs::exists(&files.range_delivery_intent)?
            || fs::exists(&files.range_delivery_receipt)?)
    }

    /// Publication evidence for a range request, reusing the same state shape as whole-object
    /// requests so the repair audit applies identical state-transition rules.
    pub(crate) fn inspect_range_publication(
        &self,
        request: &Id,
        destination: &Id,
        source: &ReadTicket,
        range: ByteRange,
    ) -> Result<PublicationState> {
        let files = Files::new(self, request, destination);
        let stage = receipts::load_range_stage(&files.range_stage_receipt)?;
        let stage_receipt = if let Some(stage) = &stage {
            receipts::check_range_integrity(stage)?;
            if stage.request != *request
                || stage.source != *source
                || stage.range != range
                || !fs::matches(
                    &files.staged,
                    stage.result.digest,
                    stage.result.length,
                )?
            {
                return Err(Error::Corrupt(format!(
                    "range staged receipt identity differs for {request}"
                )));
            }
            true
        } else {
            false
        };
        let intent = receipts::load_range_intent(&files.range_delivery_intent)?;
        if let Some(intent) = &intent {
            if intent.request != *request
                || intent.destination != *destination
                || intent.source != *source
                || intent.range != range
            {
                return Err(Error::Corrupt(format!(
                    "range delivery intent identity differs for {request}"
                )));
            }
        }
        let receipt = receipts::load_range_delivery(&files.range_delivery_receipt)?;
        let delivered_bytes = fs::exists(&files.delivered)?;
        if let Some(receipt) = &receipt {
            receipts::check_delivery_range_integrity(receipt)?;
            if receipt.request != *request
                || receipt.destination != *destination
                || receipt.source != *source
                || receipt.range != range
            {
                return Err(Error::Corrupt(format!(
                    "range delivery receipt identity differs for {request}"
                )));
            }
            self.check_range_destination(&files, receipt)?;
        } else if delivered_bytes && intent.is_some() {
            let expected = intent.as_ref().expect("intent present");
            self.check_range_destination(&files, expected)?;
        }
        Ok(PublicationState {
            staged_bytes: fs::exists(&files.staged)?,
            stage_receipt,
            delivery_intent: intent.is_some(),
            delivery_receipt: receipt.is_some(),
            delivery_temp: fs::exists(&files.delivery_temp)?,
            delivered_bytes,
        })
    }

    pub(crate) fn clear_staged_range(&self, request: &Id, destination: &Id) -> Result<u64> {
        let files = Files::new(self, request, destination);
        if let Some(intent) = receipts::load_range_intent(&files.range_delivery_intent)? {
            let Some(done) = receipts::load_range_delivery(&files.range_delivery_receipt)? else {
                return Err(Error::Conflict(format!(
                    "request {request} has an unfinished range delivery intent"
                )));
            };
            require_expected(&done, &intent, "completed range delivery", request)?;
            fs::remove_if_exists(&files.range_delivery_intent)?;
        }
        let size = match fs::open(&files.staged) {
            Ok(file) => fs::metadata_len(&file, &files.staged)?,
            Err(error) if error.is_missing_file() => 0,
            Err(error) => return Err(error),
        };
        fs::remove_if_exists(&files.range_stage_receipt)?;
        fs::remove_if_exists(&files.staged)?;
        fs::remove_if_exists(&files.delivery_temp)?;
        Ok(size)
    }

    pub(crate) fn publish_delivery(
        &self,
        request: &Id,
        destination: &Id,
        ticket: &ReadTicket,
        fault: Fault,
    ) -> Result<Delivered> {
        let files = Files::new(self, request, destination);
        let expected = Delivered {
            request: request.clone(),
            destination: destination.clone(),
            ticket: ticket.clone(),
        };
        if let Some(receipt) = receipts::load_delivery(&files.delivery_receipt)? {
            require_expected(&receipt, &expected, "delivery receipt", request)?;
            self.check_destination(&files, &receipt)?;
            fs::remove_if_exists(&files.delivery_intent)?;
            return Ok(receipt);
        }
        let intent = receipts::load_intent(&files.delivery_intent)?;
        if let Some(intent) = intent {
            require_expected(&intent, &expected, "delivery intent", request)?;
        } else {
            if fs::exists(&files.delivered)? {
                return Err(Error::Conflict(format!(
                    "delivery destination {destination} already exists"
                )));
            }
            self.staged(request, destination, ticket)?
                .ok_or_else(|| Error::Conflict(format!("request {request} is not staged")))?;
            receipts::save_intent(&files.delivery_intent, &expected)?;
        }
        if fs::exists(&files.delivered)? {
            self.check_destination(&files, &expected)?;
        } else {
            self.staged(request, destination, ticket)?
                .ok_or_else(|| Error::Conflict(format!("request {request} is not staged")))?;
            copy_to_temp(&files, ticket)?;
            fault.check(Stop::DeliveryTemp)?;
            fs::rename(&files.delivery_temp, &files.delivered)?;
            fault.check(Stop::DeliveryRename)?;
        }
        receipts::save_delivery(&files.delivery_receipt, &expected)?;
        fault.check(Stop::DeliveryReceipt)?;
        fs::remove_if_exists(&files.delivery_intent)?;
        Ok(expected)
    }

    fn check_destination(&self, files: &Files, receipt: &Delivered) -> Result<()> {
        if !fs::matches(
            &files.delivered,
            receipt.ticket.digest,
            receipt.ticket.length,
        )? {
            return Err(Error::Corrupt(format!(
                "published delivery {} no longer matches request {}",
                receipt.destination, receipt.request
            )));
        }
        Ok(())
    }

    pub fn delivery_receipt(&self, request: &Id) -> Result<Delivered> {
        let path = self
            .path()
            .join("receipts")
            .join(format!("{request}.delivery.v1"));
        let receipt = receipts::load_delivery(&path)?
            .ok_or_else(|| Error::Missing(format!("delivery receipt for {request}")))?;
        if receipt.request != *request {
            return Err(Error::Corrupt(format!(
                "delivery receipt file has wrong request id for {request}"
            )));
        }
        Ok(receipt)
    }

    pub fn audit_delivery(&self, request: &Id) -> Result<Delivered> {
        let receipt = self.delivery_receipt(request)?;
        let files = Files::new(self, request, &receipt.destination);
        let catalog = self.catalog()?;
        let archived = catalog.at_generation(&receipt.ticket.asset)?;
        if archived.ticket_at(&receipt.ticket.location)? != receipt.ticket {
            return Err(Error::Corrupt(format!(
                "delivery {request} differs from the archived generation"
            )));
        }
        self.check_destination(&files, &receipt)?;
        Ok(receipt)
    }

    pub fn delivery_path(&self, destination: &Id) -> PathBuf {
        self.path()
            .join("delivered")
            .join(format!("{destination}.bin"))
    }

    pub(crate) fn has_delivery_intent(&self, request: &Id, destination: &Id) -> Result<bool> {
        let files = Files::new(self, request, destination);
        Ok(fs::exists(&files.delivery_intent)? || fs::exists(&files.delivery_receipt)?)
    }

    pub(crate) fn clear_staged(&self, request: &Id, destination: &Id) -> Result<u64> {
        let files = Files::new(self, request, destination);
        if let Some(intent) = receipts::load_intent(&files.delivery_intent)? {
            let Some(done) = receipts::load_delivery(&files.delivery_receipt)? else {
                return Err(Error::Conflict(format!(
                    "request {request} has an unfinished delivery intent"
                )));
            };
            require_expected(&done, &intent, "completed delivery", request)?;
            fs::remove_if_exists(&files.delivery_intent)?;
        }
        let size = match fs::open(&files.staged) {
            Ok(file) => fs::metadata_len(&file, &files.staged)?,
            Err(error) if error.is_missing_file() => 0,
            Err(error) => return Err(error),
        };
        fs::remove_if_exists(&files.stage_receipt)?;
        fs::remove_if_exists(&files.staged)?;
        fs::remove_if_exists(&files.delivery_temp)?;
        Ok(size)
    }
}

fn copy_to_temp(files: &Files, ticket: &ReadTicket) -> Result<()> {
    if fs::matches(&files.delivery_temp, ticket.digest, ticket.length)? {
        return Ok(());
    }
    fs::remove_if_exists(&files.delivery_temp)?;
    let mut source = fs::open(&files.staged)?;
    let mut target = fs::new_file(&files.delivery_temp)?;
    let copied = io::copy(&mut source, &mut target)
        .map_err(|error| Error::io("copy staged archive to", &files.delivery_temp, error))?;
    fs::sync_file(&target, &files.delivery_temp)?;
    fs::sync_parent(&files.delivery_temp)?;
    if copied != ticket.length || !fs::matches(&files.delivery_temp, ticket.digest, ticket.length)?
    {
        return Err(Error::Corrupt(format!(
            "temporary delivery failed verification at {}",
            files.delivery_temp.display()
        )));
    }
    Ok(())
}

fn copy_range_to_temp(files: &Files, result: &ReadTicket) -> Result<()> {
    copy_to_temp(files, result)
}

fn require_expected<T: PartialEq>(
    actual: &T,
    expected: &T,
    kind: &str,
    request: &Id,
) -> Result<()> {
    if actual != expected {
        return Err(Error::Corrupt(format!(
            "{kind} identity differs for {request}"
        )));
    }
    Ok(())
}

pub fn check_file(path: &Path, ticket: &ReadTicket) -> Result<bool> {
    fs::matches(path, ticket.digest, ticket.length)
}
