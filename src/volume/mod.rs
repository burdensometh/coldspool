mod drive;
mod drive_set;
mod format;
mod media;
mod trace;

pub use drive::{Drive, ReadTicket};
pub use drive_set::DriveSet;
pub use format::{Layout, Location, Record, RecordKind, Watermark};
pub(crate) use media::NewRecord;
pub use media::{Media, TailSummary, VolumeInfo, VolumeState, WriteStats};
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
