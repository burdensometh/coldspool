use crate::{
    Error, Id, Result, fs,
    volume::{MAX_VOLUME, MIN_VOLUME, Media},
    wire,
};
use std::{
    fs::{File, OpenOptions, TryLockError},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const HEADER: &str = "COLD-SPOOL-CONFIG-V1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub drive: Id,
    pub default_capacity: u64,
    pub max_batch_bytes: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            drive: Id::new("drive-0").expect("valid default drive name"),
            default_capacity: 128 * 1024 * 1024,
            max_batch_bytes: 128 * 1024 * 1024,
        }
    }
}

impl Config {
    pub const MAX_BATCH_BYTES: u64 = 256 * 1024 * 1024;

    fn validate(&self) -> Result<()> {
        if !(MIN_VOLUME..=MAX_VOLUME).contains(&self.default_capacity) {
            return Err(Error::Invalid(format!(
                "default capacity must be {MIN_VOLUME}..={MAX_VOLUME}"
            )));
        }
        if !(1..=Self::MAX_BATCH_BYTES).contains(&self.max_batch_bytes) {
            return Err(Error::Invalid(format!(
                "batch byte limit must be 1..={}",
                Self::MAX_BATCH_BYTES
            )));
        }
        Ok(())
    }

    fn write(&self, path: &Path) -> Result<()> {
        wire::store(
            path,
            HEADER,
            &format!(
                "{}\t{}\t{}\n",
                self.drive, self.default_capacity, self.max_batch_bytes
            ),
        )
    }

    fn read(path: &Path) -> Result<Self> {
        let row = wire::one_row(path, HEADER)?;
        let [drive, default_capacity, max_batch_bytes] = wire::fields(&row)?;
        let config = Self {
            drive: wire::parsed(drive, "drive id")?,
            default_capacity: wire::number(default_capacity, "default capacity")?,
            max_batch_bytes: wire::number(max_batch_bytes, "maximum batch bytes")?,
        };
        config
            .validate()
            .map_err(|error| Error::Corrupt(error.to_string()))?;
        Ok(config)
    }
}

pub struct Spool {
    root: PathBuf,
    config: Config,
    _lock: File,
}

impl Spool {
    pub fn init(root: impl AsRef<Path>, config: Config) -> Result<Self> {
        let root = root.as_ref();
        config.validate()?;
        fs::dir(root)?;
        let lock = acquire(root)?;
        let config_path = root.join("config.v1");
        if fs::exists(&config_path)? {
            let existing = Config::read(&config_path)?;
            if existing != config {
                return Err(Error::Conflict(
                    "archive already exists with different settings".into(),
                ));
            }
            check_layout(root)?;
        } else {
            for directory in directories(root) {
                fs::dir(&directory)?;
                fs::sync_directory(&directory)?;
            }
            config.write(&config_path)?;
        }
        Ok(Self {
            root: root.to_owned(),
            config,
            _lock: lock,
        })
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        let config_path = root.join("config.v1");
        if !fs::exists(&config_path)? {
            return Err(Error::Missing(format!("archive at {}", root.display())));
        }
        let lock = acquire(root)?;
        let config = Config::read(&config_path)?;
        check_layout(root)?;
        Ok(Self {
            root: root.to_owned(),
            config,
            _lock: lock,
        })
    }

    pub fn path(&self) -> &Path {
        &self.root
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn media(&self) -> Media {
        Media::new(self.root.join("volumes"))
    }

    pub(crate) fn state(&self, path: &str) -> PathBuf {
        self.root.join(path)
    }

    /// Current Unix epoch seconds, or an error if the clock is before 1970.
    pub(crate) fn now(&self) -> Result<u64> {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .map_err(|_| Error::Invalid("system clock is before the Unix epoch".into()))
    }
}

fn directories(root: &Path) -> [PathBuf; 8] {
    [
        "volumes",
        "catalog",
        "ingest",
        "retrieve",
        "staging",
        "delivered",
        "repair",
        "receipts",
    ]
    .map(|name| root.join(name))
}

fn check_layout(root: &Path) -> Result<()> {
    for directory in directories(root) {
        match directory.metadata() {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => {
                return Err(Error::Corrupt(format!(
                    "{} is not a directory",
                    directory.display()
                )));
            }
            Err(error) => return Err(Error::io("inspect archive layout", &directory, error)),
        }
    }
    Ok(())
}

fn acquire(root: &Path) -> Result<File> {
    let path = root.join(".coldspool.lock");
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(|error| Error::io("open lock", &path, error))?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(TryLockError::WouldBlock) => Err(Error::Busy),
        Err(TryLockError::Error(error)) => Err(Error::io("lock", path, error)),
    }
}
