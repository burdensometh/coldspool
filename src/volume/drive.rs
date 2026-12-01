use super::{
    Event, Location, Media, Trace,
    format::{IndexEntry, read_record},
    media::OpenVolume,
    seek,
};
use crate::{Asset, Digest, Error, Id, Result, fs};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadTicket {
    pub asset: Asset,
    pub location: Location,
    pub length: u64,
    pub digest: Digest,
}

pub struct Drive {
    name: Id,
    mounted: Option<Mounted>,
    trace: Trace,
}

struct Mounted {
    volume: OpenVolume,
    index: Vec<IndexEntry>,
    cursor: u64,
}

impl Drive {
    pub fn new(name: Id) -> Self {
        Self {
            name,
            mounted: None,
            trace: Trace::default(),
        }
    }

    pub fn name(&self) -> &Id {
        &self.name
    }

    pub fn mounted_volume(&self) -> Option<&Id> {
        self.mounted.as_ref().map(|drive| &drive.volume.info.id)
    }

    pub fn trace(&self) -> &Trace {
        &self.trace
    }

    pub fn into_trace(self) -> Trace {
        self.trace
    }

    pub fn unmount(&mut self) {
        if let Some(mounted) = self.mounted.take() {
            self.trace.emit(Event::Unmounted {
                volume: mounted.volume.info.id,
            });
        }
    }

    pub fn mount(&mut self, media: &Media, id: &Id) -> Result<()> {
        if self.mounted_volume() == Some(id) {
            return Ok(());
        }
        self.unmount();
        if media.retired(id)? {
            return Err(Error::Conflict(format!("volume {id} is retired")));
        }
        let mut volume = media.open_validated(id, false)?;
        let index = volume.index()?;
        let index_bytes = volume.info.watermark.committed_end() - volume.info.watermark.data_end;
        seek(&mut volume.file, &volume.path, 0)?;
        self.mounted = Some(Mounted {
            volume,
            index,
            cursor: 0,
        });
        self.trace.emit(Event::Mounted {
            volume: id.clone(),
            index_bytes,
        });
        Ok(())
    }

    pub fn read(&mut self, ticket: &ReadTicket) -> Result<Vec<u8>> {
        self.read_with_gap(ticket, 0)
    }

    pub fn read_with_gap(&mut self, ticket: &ReadTicket, max_gap_bytes: u64) -> Result<Vec<u8>> {
        let Some(mounted) = &mut self.mounted else {
            return Err(Error::Conflict(format!(
                "drive {} has no mounted volume",
                self.name
            )));
        };
        if mounted.volume.info.id != ticket.location.volume {
            return Err(Error::Conflict(format!(
                "drive {} is mounted on {} for request to {}",
                self.name, mounted.volume.info.id, ticket.location
            )));
        }
        let result = mounted.read(ticket, &mut self.trace, max_gap_bytes);
        if result.is_err() {
            self.unmount();
        }
        result
    }
}

impl Mounted {
    fn read(
        &mut self,
        expected: &ReadTicket,
        trace: &mut Trace,
        max_gap_bytes: u64,
    ) -> Result<Vec<u8>> {
        let target = &expected.location;
        let item = self
            .index
            .binary_search_by_key(&target.offset, |entry| entry.offset)
            .ok()
            .and_then(|index| self.index.get(index))
            .ok_or_else(|| {
                Error::Corrupt(format!("position {target} is not in the sealed index"))
            })?;
        if item.end != target.end {
            return Err(Error::Corrupt(format!("sealed extent differs at {target}")));
        }
        if self.cursor != target.offset {
            let gap = target.offset.saturating_sub(self.cursor);
            if gap != 0 && gap <= max_gap_bytes {
                fs::skip(&mut self.volume.file, &self.volume.path, gap)?;
                trace.emit(Event::Gap {
                    volume: target.volume.clone(),
                    from: self.cursor,
                    to: target.offset,
                });
            } else {
                seek(&mut self.volume.file, &self.volume.path, target.offset)?;
                trace.emit(Event::Seek {
                    volume: target.volume.clone(),
                    from: self.cursor,
                    to: target.offset,
                });
            }
            self.cursor = target.offset;
        }
        let (record, checksum) = read_record(
            &mut self.volume.file,
            &self.volume.path,
            &target.volume,
            target.offset,
            item.end,
        )?;
        if checksum != item.header_digest
            || record.asset != expected.asset
            || record.location != *target
            || record.length != expected.length
            || record.digest != expected.digest
        {
            return Err(Error::Corrupt(format!(
                "media identity or header checksum disagrees at {target}"
            )));
        }
        let bytes = self.volume.payload(&record)?;
        self.cursor = target.end;
        trace.emit(Event::Read {
            volume: target.volume.clone(),
            offset: target.offset,
            frame_bytes: target.span(),
            payload_bytes: record.length,
        });
        if Digest::of(&bytes) != expected.digest {
            return Err(Error::Corrupt(format!(
                "payload checksum mismatch at {target}"
            )));
        }
        Ok(bytes)
    }
}
