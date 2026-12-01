use crate::{Error, Id, Result, Spool, fs, staging::receipts, wire};
use std::{
    collections::BTreeSet,
    fmt::Write,
    path::{Path, PathBuf},
};

const IMPORT_HEADER: &str = "COLD-SPOOL-DELIVERY-IMPORT-V2";

/// Durable boundary of the v1 receipt migration.
///
/// `imported` names every legacy request whose confirmed v1 receipt already occupies a
/// journal position. `complete` flips only after a full scan found no remaining receipt.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ImportState {
    pub(crate) imported: BTreeSet<Id>,
    pub(crate) complete: bool,
}

impl ImportState {
    fn path(spool: &Spool) -> PathBuf {
        spool.path().join("deliveries").join("import.v2")
    }

    pub(crate) fn load(spool: &Spool) -> Result<Self> {
        let path = Self::path(spool);
        let rows = match wire::rows(&path, IMPORT_HEADER) {
            Ok(rows) => rows,
            Err(error) if error.is_missing_file() => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        let mut imported = BTreeSet::new();
        let mut complete = false;
        for row in rows {
            let (tag, value) = row
                .split_once('\t')
                .ok_or_else(|| Error::Corrupt("import state row missing tag".into()))?;
            match tag {
                "I" => {
                    if !imported.insert(wire::parsed(value, "imported request")?) {
                        return Err(Error::Corrupt(format!("import state lists {value} twice")));
                    }
                }
                "D" => {
                    if value != "complete" {
                        return Err(Error::Corrupt(format!(
                            "unknown import state marker {value:?}"
                        )));
                    }
                    complete = true;
                }
                _ => return Err(Error::Corrupt(format!("unknown import row tag {tag:?}"))),
            }
        }
        Ok(Self { imported, complete })
    }

    pub(crate) fn save(&self, spool: &Spool) -> Result<()> {
        let directory = spool.path().join("deliveries");
        fs::dir(&directory)?;
        let mut body = String::new();
        for request in &self.imported {
            writeln!(body, "I\t{request}").expect("string write");
        }
        if self.complete {
            body.push_str("D\tcomplete\n");
        }
        wire::store(&Self::path(spool), IMPORT_HEADER, &body)
    }
}

/// A legacy receipt discovered on disk, paired with the queue sequence that orders it.
#[derive(Clone, Debug)]
pub(crate) struct LegacyReceipt {
    pub(crate) request: Id,
    pub(crate) sequence: Option<u64>,
    pub(crate) path: PathBuf,
}

/// List every `receipts/REQUEST.delivery.v1` file in stable, position-deterministic order.
///
/// Ordering prefers the request's durable queue sequence (the order retrievals were
/// accepted). A receipt whose request left the queue still orders deterministically by id.
pub(crate) fn scan(spool: &Spool) -> Result<Vec<LegacyReceipt>> {
    let directory = spool.path().join("receipts");
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(Error::io("list legacy receipts", &directory, error)),
    };
    let sequences = spool
        .requests()?
        .into_iter()
        .map(|request| (request.id, request.sequence))
        .collect::<BTreeSet<_>>();
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| Error::io("read receipt entry", &directory, error))?;
        let name = entry.file_name();
        let Some(stem) = name.to_str().and_then(journal_legacy_stem) else {
            continue;
        };
        let request: Id = wire::parsed(stem, "legacy receipt file")?;
        let sequence = sequences
            .iter()
            .find(|(id, _)| *id == request)
            .map(|(_, sequence)| *sequence);
        found.push(LegacyReceipt {
            request,
            sequence,
            path: entry.path(),
        });
    }
    found.sort_by(|left, right| {
        left.sequence
            .cmp(&right.sequence)
            .then_with(|| left.request.cmp(&right.request))
    });
    Ok(found)
}

/// Read and structurally validate one legacy delivery receipt.
pub(crate) fn read(path: &Path) -> Result<Option<crate::staging::Delivered>> {
    receipts::load_delivery(path)
}

fn journal_legacy_stem(name: &str) -> Option<&str> {
    super::journal::legacy_stem(name)
}
