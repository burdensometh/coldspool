mod receipts;

use crate::{Digest, Error, Fault, Id, Result, Spool, Stop, fs, volume::ReadTicket};
pub use receipts::{Delivered, Staged};
use std::{
    io,
    path::{Path, PathBuf},
};

/// How long a staged blob may be reused by a new request. Existing holders are
/// never blocked by expiry; it only bounds how long a shared copy keeps
/// attracting fresh claims before it is refreshed from media.
pub const STAGE_TTL_SECS: u64 = 86_400;

struct Files {
    hold: PathBuf,
    delivered: PathBuf,
    delivery_temp: PathBuf,
    delivery_intent: PathBuf,
    delivery_receipt: PathBuf,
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
        let staging = spool.path().join("staging");
        let delivered = spool.path().join("delivered");
        let receipts = spool.path().join("receipts");
        Self {
            hold: staging.join(format!("{request}.v1")),
            delivered: delivered.join(format!("{destination}.bin")),
            delivery_temp: delivered.join(format!(".{request}.incoming")),
            delivery_intent: receipts.join(format!("{request}.intent.v1")),
            delivery_receipt: receipts.join(format!("{request}.delivery.v1")),
        }
    }
}

fn blob_directory(spool: &Spool) -> PathBuf {
    spool.path().join("staging").join("blobs")
}

fn blob_id(ticket: &ReadTicket) -> String {
    format!(
        "{}-{}-{}",
        ticket.digest, ticket.asset.generation, ticket.asset.key
    )
}

fn blob_paths(spool: &Spool, id: &str) -> (PathBuf, PathBuf) {
    let directory = blob_directory(spool);
    (
        directory.join(format!("{id}.bin")),
        directory.join(format!("{id}.v1")),
    )
}

fn expiry(staged_at: u64) -> u64 {
    staged_at.saturating_add(STAGE_TTL_SECS)
}

fn is_expired(expires_at: u64, now: u64) -> bool {
    now >= expires_at
}

impl Spool {
    pub(crate) fn inspect_publication(
        &self,
        request: &Id,
        destination: &Id,
        ticket: &ReadTicket,
    ) -> Result<PublicationState> {
        let files = Files::new(self, request, destination);
        let stage_receipt = self.staged(request, ticket)?.is_some();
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
        // A blob file with no metadata receipt is an untracked stage left by an
        // interrupted `stage-body`; a blob shared with another request is not.
        let staged_bytes = self.blob_bytes_without_meta(ticket)?;
        Ok(PublicationState {
            staged_bytes,
            stage_receipt,
            delivery_intent: intent.is_some(),
            delivery_receipt: receipt.is_some(),
            delivery_temp: fs::exists(&files.delivery_temp)?,
            delivered_bytes,
        })
    }

    /// Path of the shared staged blob bytes for `ticket`, if the store uses the
    /// content-derived layout. Exposed for inspection and tests.
    pub fn staged_blob_path(&self, ticket: &ReadTicket) -> PathBuf {
        blob_paths(self, &blob_id(ticket)).0
    }

    fn blob_bytes_without_meta(&self, ticket: &ReadTicket) -> Result<bool> {
        let id = blob_id(ticket);
        let (bytes_path, meta_path) = blob_paths(self, &id);
        Ok(fs::exists(&bytes_path)? && !fs::exists(&meta_path)?)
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

    /// Take this request's hold on a verified shared blob without touching the
    /// media. Returns `false` when no reusable blob is present (missing or
    /// expired), leaving the caller to read from the volume.
    pub(crate) fn adopt_staged(
        &self,
        request: &Id,
        ticket: &ReadTicket,
        now: u64,
        fault: Fault,
    ) -> Result<bool> {
        if self.hold(request)?.is_some() {
            return Ok(true);
        }
        let id = blob_id(ticket);
        let Some(blob) = self.load_blob(&id)? else {
            return Ok(false);
        };
        if !blob.matches(&ticket.asset, ticket.length, ticket.digest)
            || is_expired(blob.expires_at, now)
        {
            return Ok(false);
        }
        if !self.blob_file_matches(&id, ticket)? {
            return Ok(false);
        }
        let hold = receipts::Hold {
            request: request.clone(),
            blob: id,
            key: ticket.asset.key.clone(),
            generation: ticket.asset.generation,
            length: ticket.length,
            digest: ticket.digest,
            staged_at: now,
            expires_at: blob.expires_at,
        };
        self.save_hold(&hold)?;
        fault.check(Stop::StageReceipt)?;
        Ok(true)
    }

    pub(crate) fn stage_bytes(
        &self,
        request: &Id,
        ticket: &ReadTicket,
        bytes: &[u8],
        now: u64,
        fault: Fault,
    ) -> Result<Staged> {
        if bytes.len() as u64 != ticket.length || Digest::of(bytes) != ticket.digest {
            return Err(Error::Corrupt(format!(
                "cannot stage unverified bytes for {request}"
            )));
        }
        let expected = Staged {
            request: request.clone(),
            ticket: ticket.clone(),
        };
        if let Some(existing) = self.hold(request)? {
            if !existing.matches(&ticket.asset, ticket.length, ticket.digest) {
                return Err(Error::Corrupt(format!(
                    "staged receipt for {request} names different content"
                )));
            }
            let id = blob_id(ticket);
            if existing.blob != id || !self.blob_file_matches(&id, ticket)? {
                return Err(Error::Corrupt(format!(
                    "published stage for {request} failed integrity check"
                )));
            }
            return Ok(expected);
        }
        let id = blob_id(ticket);
        let (bytes_path, meta_path) = blob_paths(self, &id);
        fs::dir(&blob_directory(self))?;
        let (staged_at, expires_at) = match self.load_blob(&id)? {
            Some(existing) => {
                if !existing.matches(&ticket.asset, ticket.length, ticket.digest) {
                    return Err(Error::Corrupt(format!(
                        "staged blob {id} has conflicting identity"
                    )));
                }
                if self.blob_file_matches(&id, ticket)? && !is_expired(existing.expires_at, now) {
                    (existing.staged_at, existing.expires_at)
                } else {
                    fs::replace(&bytes_path, bytes)?;
                    (now, expiry(now))
                }
            }
            None => {
                fs::replace(&bytes_path, bytes)?;
                (now, expiry(now))
            }
        };
        fault.check(Stop::StageBody)?;
        let blob = receipts::Blob {
            id: id.clone(),
            key: ticket.asset.key.clone(),
            generation: ticket.asset.generation,
            length: ticket.length,
            digest: ticket.digest,
            staged_at,
            expires_at,
        };
        receipts::save_blob(&meta_path, &blob)?;
        let hold = receipts::Hold {
            request: request.clone(),
            blob: id,
            key: ticket.asset.key.clone(),
            generation: ticket.asset.generation,
            length: ticket.length,
            digest: ticket.digest,
            staged_at,
            expires_at: blob.expires_at,
        };
        self.save_hold(&hold)?;
        fault.check(Stop::StageReceipt)?;
        Ok(expected)
    }

    pub(crate) fn staged(&self, request: &Id, ticket: &ReadTicket) -> Result<Option<Staged>> {
        let Some(hold) = self.hold(request)? else {
            return Ok(None);
        };
        if !hold.matches(&ticket.asset, ticket.length, ticket.digest) {
            return Err(Error::Corrupt(format!(
                "staged receipt for {request} names different content"
            )));
        }
        if hold.blob != blob_id(ticket) || !self.blob_file_matches(&hold.blob, ticket)? {
            return Err(Error::Corrupt(format!(
                "published stage for {request} failed integrity check"
            )));
        }
        Ok(Some(Staged {
            request: request.clone(),
            ticket: ticket.clone(),
        }))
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
        let hold = self
            .hold(request)?
            .ok_or_else(|| Error::Conflict(format!("request {request} is not staged")))?;
        if !hold.matches(&ticket.asset, ticket.length, ticket.digest) {
            return Err(Error::Corrupt(format!(
                "staged receipt for {request} names different content"
            )));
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
            receipts::save_intent(&files.delivery_intent, &expected)?;
        }
        if fs::exists(&files.delivered)? {
            self.check_destination(&files, &expected)?;
        } else {
            copy_to_temp(&files, &hold.blob, self, ticket)?;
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

    /// Release this request's claim on its shared blob. The physical bytes are
    /// removed only once no other hold names the same blob. Returns the number
    /// of staged bytes freed by this call.
    pub(crate) fn release_staged(&self, request: &Id, destination: &Id) -> Result<u64> {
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
        fs::remove_if_exists(&files.delivery_temp)?;
        let Some(hold) = self.hold(request)? else {
            return Ok(0);
        };
        fs::remove_if_exists(&files.hold)?;
        if self.hold_count(&hold.blob)? != 0 {
            return Ok(0);
        }
        let (bytes_path, meta_path) = blob_paths(self, &hold.blob);
        let freed = match fs::open(&bytes_path) {
            Ok(file) => fs::metadata_len(&file, &bytes_path)?,
            Err(error) if error.is_missing_file() => 0,
            Err(error) => return Err(error),
        };
        fs::remove_if_exists(&bytes_path)?;
        fs::remove_if_exists(&meta_path)?;
        Ok(freed)
    }

    /// Release a request's staged claim without demanding that its delivery
    /// finished. Used when a request is cancelled; the blob survives while any
    /// other holder remains.
    pub(crate) fn abandon_staged(&self, request: &Id, destination: &Id) -> Result<()> {
        let files = Files::new(self, request, destination);
        let Some(hold) = self.hold(request)? else {
            return Ok(());
        };
        fs::remove_if_exists(&files.hold)?;
        if self.hold_count(&hold.blob)? == 0 {
            let (bytes_path, meta_path) = blob_paths(self, &hold.blob);
            fs::remove_if_exists(&bytes_path)?;
            fs::remove_if_exists(&meta_path)?;
        }
        Ok(())
    }

    fn hold(&self, request: &Id) -> Result<Option<receipts::Hold>> {
        let path = self.path().join("staging").join(format!("{request}.v1"));
        let Some(hold) = receipts::load_hold(&path)? else {
            return Ok(None);
        };
        if hold.request != *request {
            return Err(Error::Corrupt(format!(
                "staged receipt identity differs for {request}"
            )));
        }
        let expected = format!("{}-{}-{}", hold.digest, hold.generation, hold.key);
        if hold.blob != expected {
            return Err(Error::Corrupt(format!(
                "staged receipt for {request} names the wrong blob"
            )));
        }
        Ok(Some(hold))
    }

    fn save_hold(&self, hold: &receipts::Hold) -> Result<()> {
        let path = self
            .path()
            .join("staging")
            .join(format!("{}.v1", hold.request));
        receipts::save_hold(&path, hold)
    }

    fn load_blob(&self, id: &str) -> Result<Option<receipts::Blob>> {
        let (_, meta_path) = blob_paths(self, id);
        let Some(blob) = receipts::load_blob(&meta_path)? else {
            return Ok(None);
        };
        if blob.id != id {
            return Err(Error::Corrupt(format!(
                "staged blob metadata identity differs for {id}"
            )));
        }
        Ok(Some(blob))
    }

    fn blob_file_matches(&self, id: &str, ticket: &ReadTicket) -> Result<bool> {
        let (bytes_path, _) = blob_paths(self, id);
        fs::matches(&bytes_path, ticket.digest, ticket.length)
    }

    fn hold_count(&self, blob: &str) -> Result<usize> {
        let directory = self.path().join("staging");
        let entries = std::fs::read_dir(&directory)
            .map_err(|error| Error::io("list staged holds", &directory, error))?;
        let mut count = 0;
        for entry in entries {
            let entry =
                entry.map_err(|error| Error::io("read staged hold entry", &directory, error))?;
            let name = entry.file_name();
            let Some(stem) = name.to_str().and_then(|name| name.strip_suffix(".v1")) else {
                continue;
            };
            let request = crate::wire::parsed::<Id>(stem, "staged hold file")?;
            let Some(hold) = self.hold(&request)? else {
                continue;
            };
            if hold.blob == blob {
                count += 1;
            }
        }
        Ok(count)
    }
}

fn copy_to_temp(files: &Files, blob: &str, spool: &Spool, ticket: &ReadTicket) -> Result<()> {
    if fs::matches(&files.delivery_temp, ticket.digest, ticket.length)? {
        return Ok(());
    }
    fs::remove_if_exists(&files.delivery_temp)?;
    let (bytes_path, _) = blob_paths(spool, blob);
    let mut source = fs::open(&bytes_path)?;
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
