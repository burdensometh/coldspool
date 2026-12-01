use crate::Id;
use std::{fmt, io, path::PathBuf};

/// A single object whose declared previous generation does not match the archive.
///
/// `expected` and `actual` are `None` when the corresponding side has no
/// confirmed generation at all ("absent").
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleInput {
    pub key: Id,
    pub expected: Option<u64>,
    pub actual: Option<u64>,
}

#[derive(Debug)]
pub enum Error {
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    Invalid(String),
    Corrupt(String),
    Missing(String),
    Conflict(String),
    Busy,
    Capacity {
        volume: String,
        needed: u64,
        available: u64,
    },
    /// One or more declared previous generations did not match the archive;
    /// the whole batch was rejected and nothing was written.
    Stale {
        conflicts: Vec<StaleInput>,
    },
    Interrupted(crate::Stop),
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(crate) fn io(operation: &'static str, path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            operation,
            path: path.into(),
            source,
        }
    }

    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Interrupted(_) => 75,
            Self::Invalid(_) => 2,
            Self::Busy => 73,
            _ => 1,
        }
    }

    pub(crate) fn is_missing_file(&self) -> bool {
        matches!(self, Self::Io { source, .. } if source.kind() == io::ErrorKind::NotFound)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io {
                operation,
                path,
                source,
            } => write!(f, "{operation} {}: {source}", path.display()),
            Self::Invalid(message) => write!(f, "invalid input: {message}"),
            Self::Corrupt(message) => write!(f, "corrupt state: {message}"),
            Self::Missing(message) => write!(f, "not found: {message}"),
            Self::Conflict(message) => write!(f, "conflict: {message}"),
            Self::Busy => write!(f, "archive is locked by another process"),
            Self::Capacity {
                volume,
                needed,
                available,
            } => write!(
                f,
                "volume {volume}: need {needed} bytes with seal reserve, {available} available"
            ),
            Self::Stale { conflicts } => {
                write!(f, "stale archive input for {} object(s):", conflicts.len())?;
                for conflict in conflicts {
                    write!(
                        f,
                        " {}(expected {}, actual {})",
                        conflict.key,
                        conflict
                            .expected
                            .map_or_else(|| "absent".to_owned(), |g| g.to_string()),
                        conflict
                            .actual
                            .map_or_else(|| "absent".to_owned(), |g| g.to_string()),
                    )?;
                }
                Ok(())
            }
            Self::Interrupted(point) => write!(f, "controlled stop at {point}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}
