use crate::Id;
use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Mounted {
        drive: Id,
        volume: Id,
        index_bytes: u64,
    },
    Unmounted {
        drive: Id,
        volume: Id,
    },
    Seek {
        drive: Id,
        volume: Id,
        from: u64,
        to: u64,
    },
    Read {
        drive: Id,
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

    pub(super) fn emit(&mut self, event: Event) {
        match &event {
            Event::Mounted {
                volume,
                index_bytes,
                ..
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

    /// Combine independently recorded loader traces, preserving the order in which
    /// their events were supplied. Per-loader counters sum into fleet totals.
    pub fn merge(traces: impl IntoIterator<Item = Trace>) -> Trace {
        let mut merged = Trace::default();
        for trace in traces {
            merged.metrics.mounts += trace.metrics.mounts;
            merged.metrics.switches += trace.metrics.switches;
            merged.metrics.seeks += trace.metrics.seeks;
            merged.metrics.seek_bytes += trace.metrics.seek_bytes;
            merged.metrics.media_bytes += trace.metrics.media_bytes;
            merged.metrics.payload_bytes += trace.metrics.payload_bytes;
            merged.metrics.index_bytes += trace.metrics.index_bytes;
            merged.events.extend(trace.events);
        }
        merged
    }
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Mounted {
                drive,
                volume,
                index_bytes,
            } => write!(
                f,
                "mount\tdrive={drive}\t{volume}\tindex_bytes={index_bytes}"
            ),
            Self::Unmounted { drive, volume } => {
                write!(f, "unmount\tdrive={drive}\t{volume}")
            }
            Self::Seek {
                drive,
                volume,
                from,
                to,
            } => {
                write!(
                    f,
                    "seek\tdrive={drive}\t{volume}\tfrom={from}\tto={to}\tdistance={}",
                    from.abs_diff(*to)
                )
            }
            Self::Read {
                drive,
                volume,
                offset,
                frame_bytes,
                payload_bytes,
            } => {
                write!(
                    f,
                    "read\tdrive={drive}\t{volume}\toffset={offset}\tframe_bytes={frame_bytes}\tpayload_bytes={payload_bytes}"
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
