use crate::Id;
use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Mounted {
        volume: Id,
        index_bytes: u64,
    },
    Unmounted {
        volume: Id,
    },
    Seek {
        volume: Id,
        from: u64,
        to: u64,
    },
    Read {
        volume: Id,
        offset: u64,
        frame_bytes: u64,
        payload_bytes: u64,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Metrics {
    pub mounts: u64,
    pub switches: u64,
    pub seeks: u64,
    pub seek_bytes: u64,
    pub media_bytes: u64,
    pub payload_bytes: u64,
    pub index_bytes: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Trace {
    metrics: Metrics,
    events: Vec<Event>,
    previous_volume: Option<Id>,
}

impl Trace {
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    pub fn events(&self) -> &[Event] {
        &self.events
    }

    /// Sum of head movement emitted by seek events on one volume.
    ///
    /// A mount starts the head at position zero without emitting a seek, so the
    /// first access after mounting contributes its full offset.
    pub fn seek_bytes_on(&self, volume: &Id) -> u64 {
        self.events
            .iter()
            .map(|event| match event {
                Event::Seek {
                    volume: target,
                    from,
                    to,
                } if target == volume => from.abs_diff(*to),
                _ => 0,
            })
            .sum()
    }

    pub(super) fn emit(&mut self, event: Event) {
        match &event {
            Event::Mounted {
                volume,
                index_bytes,
            } => {
                self.metrics.mounts += 1;
                self.metrics.index_bytes += index_bytes;
                if self
                    .previous_volume
                    .as_ref()
                    .is_some_and(|previous| previous != volume)
                {
                    self.metrics.switches += 1;
                }
                self.previous_volume = Some(volume.clone());
            }
            Event::Unmounted { .. } => {}
            Event::Seek { from, to, .. } => {
                self.metrics.seeks += 1;
                self.metrics.seek_bytes += from.abs_diff(*to);
            }
            Event::Read {
                frame_bytes,
                payload_bytes,
                ..
            } => {
                self.metrics.media_bytes += frame_bytes;
                self.metrics.payload_bytes += payload_bytes;
            }
        }
        self.events.push(event);
    }
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Mounted {
                volume,
                index_bytes,
            } => write!(f, "mount\t{volume}\tindex_bytes={index_bytes}"),
            Self::Unmounted { volume } => write!(f, "unmount\t{volume}"),
            Self::Seek { volume, from, to } => {
                write!(
                    f,
                    "seek\t{volume}\tfrom={from}\tto={to}\tdistance={}",
                    from.abs_diff(*to)
                )
            }
            Self::Read {
                volume,
                offset,
                frame_bytes,
                payload_bytes,
            } => {
                write!(
                    f,
                    "read\t{volume}\toffset={offset}\tframe_bytes={frame_bytes}\tpayload_bytes={payload_bytes}"
                )
            }
        }
    }
}

impl fmt::Display for Metrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "mounts={}\tswitches={}\tseeks={}\tseek_bytes={}\tmedia_bytes={}\tpayload_bytes={}\tindex_bytes={}",
            self.mounts,
            self.switches,
            self.seeks,
            self.seek_bytes,
            self.media_bytes,
            self.payload_bytes,
            self.index_bytes,
        )
    }
}
