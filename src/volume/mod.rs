mod drive;
mod format;
mod media;
mod trace;

pub mod test_support;

pub use drive::{Drive, ReadTicket};
pub use format::{IndexGeneration, Layout, Location, Record, RecordKind, Watermark};
pub(crate) use media::NewRecord;
pub use media::{Media, ReindexReceipt, TailSummary, VolumeInfo, VolumeState, WriteStats};
pub use trace::{Event, Metrics, Trace};

use crate::{Error, Result};
use std::{
    fs::File,
    io::{Seek, SeekFrom},
    path::Path,
};

pub const MAX_PAYLOAD: u64 = 64 * 1024 * 1024;
pub const MAX_VOLUME: u64 = 1024 * 1024 * 1024 * 1024;
pub const MIN_VOLUME: u64 = 512;
const MAX_RECORDS: u64 = 250_000;

fn seek(file: &mut File, path: &Path, position: u64) -> Result<()> {
    file.seek(SeekFrom::Start(position))
        .map_err(|error| Error::io("seek", path, error))?;
    Ok(())
}
