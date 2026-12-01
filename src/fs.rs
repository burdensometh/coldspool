use crate::{Digest, Error, Result};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

pub(crate) fn open(path: &Path) -> Result<File> {
    File::open(path).map_err(|error| Error::io("open", path, error))
}

pub(crate) fn open_rw(path: &Path) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| Error::io("open for update", path, error))
}

pub(crate) fn new_file(path: &Path) -> Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| Error::io("create", path, error))
}

pub(crate) fn dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path).map_err(|error| Error::io("create directory", path, error))
}

pub(crate) fn exists(path: &Path) -> Result<bool> {
    path.try_exists()
        .map_err(|error| Error::io("check existence", path, error))
}

pub(crate) fn sync_file(file: &File, path: &Path) -> Result<()> {
    file.sync_all()
        .map_err(|error| Error::io("sync", path, error))
}

pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    sync_file(&open(path)?, path)
}

pub(crate) fn sync_parent(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::Invalid(format!("missing parent for {}", path.display())))?;
    sync_directory(parent)
}

pub(crate) fn write(file: &mut File, path: &Path, data: &[u8]) -> Result<()> {
    file.write_all(data)
        .map_err(|error| Error::io("write", path, error))
}

pub(crate) fn read_exact(file: &mut File, path: &Path, bytes: &mut [u8]) -> Result<()> {
    file.read_exact(bytes)
        .map_err(|error| Error::io("read", path, error))
}

pub(crate) fn skip(file: &mut File, path: &Path, bytes: u64) -> Result<()> {
    let mut limited = file.take(bytes);
    let copied =
        io::copy(&mut limited, &mut io::sink()).map_err(|error| Error::io("skip", path, error))?;
    if copied != bytes {
        return Err(Error::Corrupt(format!(
            "media ended {} bytes early in {}",
            bytes - copied,
            path.display()
        )));
    }
    Ok(())
}

pub(crate) fn remove_if_exists(path: &Path) -> Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => {
            sync_parent(path)?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(Error::io("remove", path, error)),
    }
}

pub(crate) fn rename(from: &Path, to: &Path) -> Result<()> {
    fs::rename(from, to).map_err(|error| Error::io("rename to", to, error))?;
    sync_parent(to)
}

pub(crate) fn write_durable(path: &Path, data: &[u8]) -> Result<()> {
    let mut file = new_file(path)?;
    write(&mut file, path, data)?;
    sync_file(&file, path)?;
    sync_parent(path)
}

pub(crate) fn replace(path: &Path, data: &[u8]) -> Result<()> {
    let mut name = path
        .file_name()
        .ok_or_else(|| Error::Invalid("missing file name".into()))?
        .to_os_string();
    name.push(".next");
    let temporary = path.with_file_name(name);
    remove_if_exists(&temporary)?;
    write_durable(&temporary, data)?;
    rename(&temporary, path)
}

pub(crate) fn read_limited(path: &Path, bytes: u64) -> Result<Vec<u8>> {
    let mut file = open(path)?.take(bytes + 1);
    let mut output = Vec::new();
    file.read_to_end(&mut output)
        .map_err(|error| Error::io("read", path, error))?;
    if output.len() as u64 > bytes {
        return Err(Error::Invalid(format!(
            "{} exceeds {bytes} bytes",
            path.display()
        )));
    }
    Ok(output)
}

pub(crate) fn metadata_len(file: &File, path: &Path) -> Result<u64> {
    file.metadata()
        .map(|metadata| metadata.len())
        .map_err(|error| Error::io("inspect length", path, error))
}

pub(crate) fn matches(path: &Path, digest: Digest, length: u64) -> Result<bool> {
    let file = match open(path) {
        Ok(file) => file,
        Err(error) if error.is_missing_file() => return Ok(false),
        Err(error) => return Err(error),
    };
    if metadata_len(&file, path)? != length {
        return Ok(false);
    }
    let actual = Digest::read(file.take(length.saturating_add(1)))
        .map_err(|error| Error::io("verify", path, error))?;
    Ok(actual == (digest, length))
}
