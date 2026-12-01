use coldspool::{Error, Result};
use std::{ffi::OsString, fmt::Display, path::PathBuf, str::FromStr};

pub(crate) struct Arguments {
    items: Vec<String>,
}

impl Arguments {
    pub(crate) fn from_env(raw: impl IntoIterator<Item = OsString>) -> Result<Self> {
        let items = raw
            .into_iter()
            .skip(1)
            .map(|item| {
                item.into_string()
                    .map_err(|_| Error::Invalid("arguments must be valid UTF-8".into()))
            })
            .collect::<Result<_>>()?;
        Ok(Self { items })
    }

    pub(crate) fn next(&mut self) -> Option<String> {
        if self.items.is_empty() {
            return None;
        }
        Some(self.items.remove(0))
    }

    pub(crate) fn required(&mut self, name: &str) -> Result<String> {
        let value = self
            .next()
            .ok_or_else(|| Error::Invalid(format!("missing {name}")))?;
        if value.starts_with("--") {
            return Err(Error::Invalid(format!(
                "unexpected option {value:?} while reading {name}"
            )));
        }
        Ok(value)
    }

    pub(crate) fn parse<T>(&mut self, name: &str) -> Result<T>
    where
        T: FromStr,
        T::Err: Display,
    {
        parse(&self.required(name)?, name)
    }

    pub(crate) fn option_path(&mut self, name: &str) -> Result<Option<PathBuf>> {
        self.take_option(name).map(|value| value.map(PathBuf::from))
    }

    pub(crate) fn option<T>(&mut self, name: &str) -> Result<Option<T>>
    where
        T: FromStr,
        T::Err: Display,
    {
        self.take_option(name)?
            .map(|value| parse(&value, name))
            .transpose()
    }

    pub(crate) fn flag(&mut self, name: &str) -> Result<bool> {
        let Some(position) = self.pick_option(name)? else {
            return Ok(false);
        };
        self.items.remove(position);
        Ok(true)
    }

    /// Collect every occurrence of a `NAME VALUE` option pair, in order.
    pub(crate) fn options(&mut self, name: &str) -> Result<Vec<String>> {
        let mut values = Vec::new();
        while let Some(position) = self.items.iter().position(|item| item == name) {
            self.items.remove(position);
            if self
                .items
                .get(position)
                .is_none_or(|value| value.starts_with("--"))
            {
                return Err(Error::Invalid(format!("missing value for {name}")));
            }
            values.push(self.items.remove(position));
        }
        Ok(values)
    }

    fn take_option(&mut self, name: &str) -> Result<Option<String>> {
        let Some(position) = self.pick_option(name)? else {
            return Ok(None);
        };
        self.items.remove(position);
        if self
            .items
            .get(position)
            .is_none_or(|value| value.starts_with("--"))
        {
            return Err(Error::Invalid(format!("missing value for {name}")));
        }
        Ok(Some(self.items.remove(position)))
    }

    fn pick_option(&self, name: &str) -> Result<Option<usize>> {
        let mut matches = self
            .items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| (item == name).then_some(index));
        let first = matches.next();
        if matches.next().is_some() {
            return Err(Error::Invalid(format!("repeated option {name}")));
        }
        Ok(first)
    }

    pub(crate) fn finish(&self) -> Result<()> {
        if let Some(extra) = self.items.first() {
            return Err(Error::Invalid(format!("unexpected argument {extra:?}")));
        }
        Ok(())
    }

    pub(crate) fn into_items(self) -> impl Iterator<Item = String> {
        self.items.into_iter()
    }
}

fn parse<T>(value: &str, name: &str) -> Result<T>
where
    T: FromStr,
    T::Err: Display,
{
    value
        .parse()
        .map_err(|error| Error::Invalid(format!("{name} {value:?}: {error}")))
}
