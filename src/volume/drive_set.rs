use super::{Drive, Media, ReadTicket, Trace};
use crate::{Error, Id, Result};

/// A fleet of independent loading devices. Each loader keeps its own mounted
/// volume, head position and seek trace, so distinct volumes can be served in
/// parallel without one loader disturbing another's tape position.
pub struct DriveSet {
    drives: Vec<Drive>,
}

impl DriveSet {
    pub fn new(names: impl IntoIterator<Item = Id>) -> Self {
        let drives = names.into_iter().map(Drive::new).collect();
        Self { drives }
    }

    pub fn len(&self) -> usize {
        self.drives.len()
    }

    pub fn is_empty(&self) -> bool {
        self.drives.is_empty()
    }

    pub fn names(&self) -> impl Iterator<Item = &Id> {
        self.drives.iter().map(Drive::name)
    }

    fn lane(&mut self, loader: &Id) -> Result<&mut Drive> {
        self.drives
            .iter_mut()
            .find(|drive| drive.name() == loader)
            .ok_or_else(|| Error::Conflict(format!("loader {loader} is not configured")))
    }

    /// Stage one request on its assigned loader. A remount happens only when the
    /// loader's current volume differs, so a reload always starts measuring from
    /// that volume's head position.
    pub fn stage_lane(
        &mut self,
        loader: &Id,
        media: &Media,
        ticket: &ReadTicket,
    ) -> Result<Vec<u8>> {
        let drive = self.lane(loader)?;
        drive.mount(media, &ticket.location.volume)?;
        drive.read(ticket)
    }

    /// Per-loader traces in fleet configuration order.
    pub fn into_traces(self) -> Vec<Trace> {
        let mut drives = self.drives;
        drives.iter_mut().for_each(Drive::unmount);
        drives.into_iter().map(Drive::into_trace).collect()
    }
}
