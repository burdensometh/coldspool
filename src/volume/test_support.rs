//! Fixture helpers for reproducing native v1 sealed media.
//!
//! Production code never writes a v1 footer anymore, but archives sealed by
//! older builds remain supported forever. These helpers let integration tests
//! turn a sealed volume into a genuine v1 layout and prove the reader and the
//! segment-index upgrade handle the legacy format.

use crate::{
    Spool,
    volume::{Record, format::record_header_digest},
};
use std::{
    fs::OpenOptions,
    io::{Seek, SeekFrom, Write},
};

const MARK_HEADER: &str = "COLD-SPOOL-WATERMARK-V1";

/// Rewrite a currently sealed volume's footer as the legacy v1 index and mark
/// its watermark with the original four-field v1 generation.
pub fn seal_as_v1(spool: &Spool, volume: &crate::Id) {
    let media = spool.media();
    let info = media.info(volume).expect("fixture volume exists");
    let watermark = info.watermark;
    let entries: Vec<_> = media
        .records(volume)
        .expect("fixture records read")
        .iter()
        .map(record_entry)
        .collect();
    let bytes = crate::volume::format::encode_index_fixture(&entries, watermark);
    let path = media.media_path(volume);
    let mut file = OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start(watermark.data_end)).unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_all().unwrap();

    let mark = media.watermark_path(volume);
    let v1_sealed_end = watermark.data_end + bytes.len() as u64;
    crate::wire::store(
        &mark,
        MARK_HEADER,
        &format!(
            "{volume}\t{}\t{}\t{v1_sealed_end}\n",
            watermark.records, watermark.data_end
        ),
    )
    .expect("v1 fixture watermark stores");
}

fn record_entry(record: &Record) -> crate::volume::format::IndexEntryFixture {
    crate::volume::format::IndexEntryFixture {
        offset: record.location.offset,
        end: record.location.end,
        header_digest: record_header_digest(record),
    }
}
