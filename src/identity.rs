use crate::{Error, Result, sha256::Sha256};
use std::{fmt, io::Read, str::FromStr};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Id(String);

impl Id {
    pub const MAX_LEN: usize = 64;

    pub fn new(text: impl Into<String>) -> Result<Self> {
        let text = text.into();
        let mut bytes = text.bytes();
        if text.len() > Self::MAX_LEN
            || !bytes
                .next()
                .is_some_and(|byte| byte.is_ascii_alphanumeric())
            || !bytes.all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
            || text.ends_with('.')
        {
            return Err(Error::Invalid(format!("invalid identifier {text:?}")));
        }
        Ok(Self(text))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for Id {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        Self::new(text)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Digest(pub [u8; 32]);

impl Digest {
    pub fn of(bytes: &[u8]) -> Self {
        let mut hash = Sha256::new();
        hash.update(bytes);
        Self(hash.finish())
    }

    pub fn read(mut input: impl Read) -> std::io::Result<(Self, u64)> {
        let mut hash = Sha256::new();
        let mut count = 0;
        let mut buffer = [0; 32 * 1024];
        loop {
            let size = match input.read(&mut buffer) {
                Ok(0) => break,
                Ok(size) => size,
                Err(source) if source.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(source) => return Err(source),
            };
            hash.update(&buffer[..size]);
            count += size as u64;
        }
        Ok((Self(hash.finish()), count))
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for Digest {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Invalid("expected a 64-digit SHA-256 digest".into()));
        }
        let mut bytes = [0; 32];
        for (index, pair) in text.as_bytes().chunks_exact(2).enumerate() {
            let pair = std::str::from_utf8(pair).expect("hex is ASCII");
            bytes[index] = u8::from_str_radix(pair, 16).expect("validated hex");
        }
        Ok(Self(bytes))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Asset {
    pub key: Id,
    pub generation: u64,
}

impl Asset {
    pub fn new(key: Id, generation: u64) -> Result<Self> {
        if generation == 0 {
            return Err(Error::Invalid("generation must be nonzero".into()));
        }
        Ok(Self { key, generation })
    }
}

impl fmt::Display for Asset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.key, self.generation)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tier {
    Rush,
    #[default]
    Standard,
    Bulk,
}

impl Tier {
    pub(crate) fn from_byte(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Rush),
            1 => Ok(Self::Standard),
            2 => Ok(Self::Bulk),
            _ => Err(Error::Corrupt(format!("unknown tier {byte}"))),
        }
    }

    pub(crate) fn byte(self) -> u8 {
        match self {
            Self::Rush => 0,
            Self::Standard => 1,
            Self::Bulk => 2,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rush => "rush",
            Self::Standard => "standard",
            Self::Bulk => "bulk",
        }
    }
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_str().fmt(f)
    }
}

impl FromStr for Tier {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        match text {
            "rush" => Ok(Self::Rush),
            "standard" => Ok(Self::Standard),
            "bulk" => Ok(Self::Bulk),
            _ => Err(Error::Invalid(format!("unknown tier {text:?}"))),
        }
    }
}
