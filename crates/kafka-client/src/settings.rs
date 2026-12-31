//! Settings as names and values, as in a properties file of Java (K-22).

use std::collections::BTreeMap;
use std::ops::RangeBounds;
use std::str::FromStr;
use std::time::Duration;

use crate::{Error, Result};

/// Names and values that nobody has read yet. Each part takes what it knows, and what is left at the end is an error:
///
/// ```
/// # fn main() -> kafka_client::Result<()> {
/// use kafka_client::{ClientConfig, settings::Settings};
///
/// let mut settings = Settings::parse("bootstrap.servers=kafka:9092")?;
/// let config = ClientConfig::from_settings(&mut settings)?;
/// settings.finish()?;
/// # Ok(()) }
/// ```
#[derive(Clone, Default)]
pub struct Settings(BTreeMap<String, String>);

impl std::fmt::Debug for Settings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The values can be passwords.
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for Settings {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(all: I) -> Self {
        Settings(all.into_iter().map(|(k, v)| (k.into(), v.into())).collect())
    }
}

impl Settings {
    /// Reads the format of `java.util.Properties`.
    pub fn parse(text: &str) -> Result<Self> {
        let mut all = BTreeMap::new();
        let mut lines = text.lines();
        while let Some(line) = lines.next() {
            let mut line = line.trim_start().to_string();
            if line.is_empty() || line.starts_with(['#', '!']) {
                continue;
            }
            // An odd number of backslashes at the end: it goes on in the next line.
            while line.bytes().rev().take_while(|b| *b == b'\\').count() % 2 == 1 {
                line.pop();
                match lines.next() {
                    Some(next) => line.push_str(next.trim_start()),
                    None => break,
                }
            }
            let (name, value) = split(&line);
            all.insert(unescape(name)?, unescape(value)?);
        }
        Ok(Settings(all))
    }

    /// Fails if there is a name that nobody knows.
    pub fn finish(self) -> Result<()> {
        match self.0.into_keys().collect::<Vec<_>>() {
            unknown if unknown.is_empty() => Ok(()),
            unknown => Err(Error::Config(format!(
                "there is no setting called {}",
                unknown.join(", ")
            ))),
        }
    }

    /// Takes a value. Space around it does not count, as in Java.
    pub fn text(&mut self, name: &str) -> Option<String> {
        Some(self.0.remove(name)?.trim().to_string())
    }

    /// Takes a value as it is. Space can be a part of a password.
    pub fn exact(&mut self, name: &str) -> Option<String> {
        self.0.remove(name)
    }

    /// Takes values with commas between them.
    pub fn list(&mut self, name: &str) -> Option<Vec<String>> {
        let text = self.text(name)?;
        let all = text.split(',').map(|v| v.trim().to_string());
        Some(all.filter(|v| !v.is_empty()).collect())
    }

    pub fn flag(&mut self, name: &str) -> Result<Option<bool>> {
        self.text(name)
            .map(|v| match v.to_ascii_lowercase().as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(wrong(name, &v, "true or false")),
            })
            .transpose()
    }

    pub fn number<T>(&mut self, name: &str, allowed: impl RangeBounds<T>) -> Result<Option<T>>
    where
        T: FromStr + PartialOrd + std::fmt::Display,
    {
        let Some(text) = self.text(name) else {
            return Ok(None);
        };
        match text.parse::<T>() {
            Ok(n) if allowed.contains(&n) => Ok(Some(n)),
            _ => Err(wrong(name, &text, &numbers(&allowed))),
        }
    }

    /// A time in milliseconds.
    pub fn millis(
        &mut self,
        name: &str,
        allowed: impl RangeBounds<u64>,
    ) -> Result<Option<Duration>> {
        Ok(self.number(name, allowed)?.map(Duration::from_millis))
    }
}

fn wrong(name: &str, value: &str, right: &str) -> Error {
    Error::Config(format!("{name} is {value:?}, and not {right}"))
}

fn numbers<T: std::fmt::Display>(allowed: &impl RangeBounds<T>) -> String {
    use std::ops::Bound::{Excluded, Included, Unbounded};
    let from = match allowed.start_bound() {
        Included(n) => format!(" from {n}"),
        Excluded(n) => format!(" above {n}"),
        Unbounded => String::new(),
    };
    let to = match allowed.end_bound() {
        Included(n) => format!(" up to {n}"),
        Excluded(n) => format!(" below {n}"),
        Unbounded => String::new(),
    };
    format!("a number{from}{to}")
}

/// The name ends at the first `=`, `:` or space that has no backslash before it.
fn split(line: &str) -> (&str, &str) {
    let mut escaped = false;
    let end = line.find(|c: char| {
        let ends = !escaped && (c == '=' || c == ':' || c.is_whitespace());
        escaped = c == '\\' && !escaped;
        ends
    });
    let Some(end) = end else {
        return (line, "");
    };
    let value = line[end..].trim_start();
    let value = value.strip_prefix(['=', ':']).unwrap_or(value);
    (&line[..end], value.trim_start())
}

fn unescape(text: &str) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('f') => out.push('\u{c}'),
            Some('u') => {
                let digits: String = chars.by_ref().take(4).collect();
                let c = u32::from_str_radix(&digits, 16)
                    .ok()
                    .and_then(char::from_u32);
                let c = c.filter(|_| digits.len() == 4);
                out.push(c.ok_or_else(|| Error::Config(format!("\\u{digits} is no character")))?);
            }
            Some(c) => out.push(c),
            None => {}
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_properties_file_is_read_as_in_java() {
        let file = "# a comment\n! another\n\n a = 1 \nb:2\nc 3\nlong=one,\\\n   two\npem=x\\ny\\\\\n\
                    na\\=me=\\u00e4\nempty=\nalone\n";
        let mut s = Settings::parse(file).unwrap();
        assert_eq!(s.exact("a").unwrap(), "1 ");
        assert_eq!(s.text("b").unwrap(), "2");
        assert_eq!(s.text("c").unwrap(), "3");
        assert_eq!(s.list("long").unwrap(), ["one", "two"]);
        assert_eq!(s.text("pem").unwrap(), "x\ny\\");
        assert_eq!(s.text("na=me").unwrap(), "ä");
        assert_eq!(s.text("empty").unwrap(), "");
        assert_eq!(s.text("alone").unwrap(), "");
        s.finish().unwrap();
        assert!(Settings::parse("a=\\u12").is_err());
    }

    #[test]
    fn wrong_settings_are_named() {
        let mut s: Settings = [("n", "7"), ("b", "yes"), ("linger.sm", "5")]
            .into_iter()
            .collect();
        let e = s.number::<u16>("n", 10..=20).unwrap_err().to_string();
        assert!(
            e.contains("n is \"7\", and not a number from 10 up to 20"),
            "{e}"
        );
        assert!(
            s.flag("b")
                .unwrap_err()
                .to_string()
                .contains("true or false")
        );
        assert_eq!(s.number::<i32>("none", ..).unwrap(), None);
        assert_eq!(format!("{s:?}"), "{\"linger.sm\"}");
        assert!(s.finish().unwrap_err().to_string().contains("linger.sm"));
    }
}
