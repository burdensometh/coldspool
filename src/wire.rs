use crate::{Digest, Error, Result, fs};
use std::{fmt::Display, path::Path, str::FromStr};

const MAX_STATE: u64 = 64 * 1024 * 1024;

pub(crate) fn number<T: FromStr>(value: &str, label: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| Error::Corrupt(format!("invalid {label}: {value:?}")))
}

pub(crate) fn parsed<T>(value: &str, label: &str) -> Result<T>
where
    T: FromStr,
    T::Err: Display,
{
    value
        .parse()
        .map_err(|error| Error::Corrupt(format!("{label}: {error}")))
}

pub(crate) fn fields<const N: usize>(line: &str) -> Result<[&str; N]> {
    let mut split = line.split('\t');
    let output = std::array::from_fn(|_| split.next());
    if split.next().is_some() || output.iter().any(Option::is_none) {
        return Err(Error::Corrupt(format!("expected {N} fields")));
    }
    Ok(output.map(|field| field.expect("checked field count")))
}

pub(crate) fn store(path: &Path, header: &str, body: &str) -> Result<()> {
    let mut contents = format!("{header}\n{body}");
    if contents.len() as u64 + 72 > MAX_STATE {
        return Err(Error::Conflict(format!(
            "{} exceeds the v1 state size limit",
            path.display()
        )));
    }
    let digest = Digest::of(contents.as_bytes());
    contents.push_str(&format!("SHA256\t{digest}\n"));
    fs::replace(path, contents.as_bytes())
}

pub(crate) fn rows(path: &Path, header: &str) -> Result<Vec<String>> {
    let bytes = fs::read_limited(path, MAX_STATE)?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Error::Corrupt(format!("{} is not valid UTF-8", path.display())))?;
    let text = text
        .strip_suffix('\n')
        .ok_or_else(|| Error::Corrupt(format!("missing final newline in {}", path.display())))?;
    let (body, checksum) = text
        .rsplit_once('\n')
        .ok_or_else(|| Error::Corrupt("missing checksum".into()))?;
    let [tag, digest] = fields(checksum)?;
    let digest: Digest = parsed(digest, "state checksum")?;
    if tag != "SHA256" || Digest::of(&bytes[..body.len() + 1]) != digest {
        return Err(Error::Corrupt(format!(
            "state checksum mismatch in {}",
            path.display()
        )));
    }
    let mut lines = body.split('\n');
    if lines.next() != Some(header) {
        return Err(Error::Corrupt(format!(
            "expected {header} in {}",
            path.display()
        )));
    }
    Ok(lines.map(str::to_owned).collect())
}

pub(crate) fn one_row(path: &Path, header: &str) -> Result<String> {
    let mut rows = rows(path, header)?;
    if rows.len() != 1 {
        return Err(Error::Corrupt(format!(
            "expected one row in {}",
            path.display()
        )));
    }
    Ok(rows.pop().expect("checked row count"))
}

pub(crate) struct Reader<'a> {
    remaining: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { remaining: bytes }
    }

    pub(crate) fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self
            .remaining
            .split_at_checked(length)
            .ok_or_else(|| Error::Corrupt("truncated media structure".into()))?;
        self.remaining = rest;
        Ok(bytes)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("checked array length"))
    }

    pub(crate) fn byte(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub(crate) fn expect(&mut self, tag: &[u8]) -> Result<()> {
        if self.take(tag.len())? != tag {
            return Err(Error::Corrupt("unexpected media marker".into()));
        }
        Ok(())
    }

    pub(crate) fn end(&self) -> Result<()> {
        if !self.remaining.is_empty() {
            return Err(Error::Corrupt(
                "unexpected bytes after media structure".into(),
            ));
        }
        Ok(())
    }
}
