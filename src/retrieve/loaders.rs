use crate::{Error, Fault, Id, Result, Spool, Stop, fs, wire};
use std::{collections::BTreeSet, fmt::Write, path::Path};

const HEADER: &str = "COLD-SPOOL-LOADERS-V2";

/// The loading devices that can each mount a volume and serve retrievals.
///
/// A v1 archive has no `loaders.v2` snapshot: it is treated as a single default
/// loader whose identity comes from `config.v1`. Adding a second loader publishes
/// this file atomically, so a failed migration leaves the old layout untouched and
/// the archive still opens as a single-loader v1 spool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoaderFleet {
    pub loaders: Vec<Id>,
}

impl LoaderFleet {
    pub fn single(default: Id) -> Self {
        Self {
            loaders: vec![default],
        }
    }

    pub fn default_loader(&self) -> &Id {
        &self.loaders[0]
    }

    fn validate(&self) -> Result<()> {
        if self.loaders.is_empty() {
            return Err(Error::Corrupt("loader fleet cannot be empty".into()));
        }
        let mut seen = BTreeSet::new();
        for loader in &self.loaders {
            if !seen.insert(loader.clone()) {
                return Err(Error::Corrupt(format!(
                    "duplicate loader identifier {loader}"
                )));
            }
        }
        Ok(())
    }

    fn write(&self, path: &Path) -> Result<()> {
        let mut body = String::new();
        for loader in &self.loaders {
            writeln!(body, "{loader}").expect("string write");
        }
        wire::store(path, HEADER, &body)
    }

    fn read(path: &Path) -> Result<Self> {
        let rows = wire::rows(path, HEADER)?;
        if rows.is_empty() {
            return Err(Error::Corrupt(format!(
                "{} lists no loaders",
                path.display()
            )));
        }
        let mut loaders = Vec::with_capacity(rows.len());
        for row in &rows {
            let [loader] = wire::fields(row)?;
            loaders.push(wire::parsed(loader, "loader id")?);
        }
        let fleet = Self { loaders };
        fleet
            .validate()
            .map_err(|error| Error::Corrupt(error.to_string()))?;
        Ok(fleet)
    }
}

impl Spool {
    /// Load the configured fleet. Archives without the v2 snapshot keep their
    /// original single-drive layout using the config's drive identity.
    pub fn loaders(&self) -> Result<LoaderFleet> {
        let path = self.state("retrieve/loaders.v2");
        match fs::exists(&path)? {
            true => LoaderFleet::read(&path),
            false => Ok(LoaderFleet::single(self.config().drive.clone())),
        }
    }

    /// Add a second (or further) loading device. The legacy default loader always
    /// remains first and keeps serving every volume it already owned. The new v2
    /// snapshot is the only file written; on failure, including a controlled stop,
    /// the v1 layout and pending queue stay intact and the migration can be retried
    /// after reopening.
    pub fn add_loader(&self, loader: &Id, fault: Fault) -> Result<LoaderFleet> {
        let mut fleet = self.loaders()?;
        if fleet.loaders.iter().any(|existing| existing == loader) {
            return Err(Error::Conflict(format!(
                "loader {loader} is already configured"
            )));
        }
        fleet.loaders.push(loader.clone());
        fleet.validate()?;
        // The controlled boundary fires before any v2 state is published, so a
        // failed second-loader initialization leaves the legacy layout and the
        // pending queue exactly as they were and the migration can be retried.
        fault.check(Stop::LoaderPublish)?;
        let path = self.state("retrieve/loaders.v2");
        fleet.write(&path)?;
        Ok(fleet)
    }
}
