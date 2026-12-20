// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "failure_record_test.rs"]
mod tests;

use std::{
  fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use super::{PersistenceError, SequenceCodec};

const CURRENT_VERSION: u32 = 1;
const SEPARATOR: &str = "---";

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Persisted minimal failing sequence and its discovery metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureRecord<T> {
  version: u32,
  property: String,
  seed: u64,
  original_len: usize,
  failure: String,
  sequence: Vec<T>,
}

fn escape_header_value(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  for ch in raw.chars() {
    match ch {
      | '\\' => out.push_str("\\\\"),
      | '\n' => out.push_str("\\n"),
      | '\r' => out.push_str("\\r"),
      | other => out.push(other),
    }
  }
  out
}

fn unescape_header_value(raw: &str, line: usize) -> Result<String, PersistenceError> {
  let mut out = String::with_capacity(raw.len());
  let mut chars = raw.chars();
  while let Some(ch) = chars.next() {
    if ch != '\\' {
      out.push(ch);
      continue;
    }
    match chars.next() {
      | Some('\\') => out.push('\\'),
      | Some('n') => out.push('\n'),
      | Some('r') => out.push('\r'),
      | Some(other) => {
        return Err(PersistenceError::InvalidHeader { line, detail: format!("unknown escape `\\{other}`") });
      },
      | None => {
        return Err(PersistenceError::InvalidHeader { line, detail: "trailing backslash".to_owned() });
      },
    }
  }
  Ok(out)
}

fn parse_seed(raw: &str, line: usize) -> Result<u64, PersistenceError> {
  let trimmed = raw.trim();
  let parsed = if let Some(hex) = trimmed.strip_prefix("0x").or_else(|| trimmed.strip_prefix("0X")) {
    u64::from_str_radix(hex, 16)
  } else {
    trimmed.parse::<u64>()
  };
  parsed.map_err(|err| PersistenceError::InvalidHeader { line, detail: format!("invalid seed `{trimmed}`: {err}") })
}

fn parse_usize(raw: &str, field: &str, line: usize) -> Result<usize, PersistenceError> {
  raw
    .trim()
    .parse::<usize>()
    .map_err(|err| PersistenceError::InvalidHeader { line, detail: format!("invalid {field} `{}`: {err}", raw.trim()) })
}

fn require_field<T>(value: Option<T>, name: &str) -> Result<T, PersistenceError> {
  value.ok_or_else(|| PersistenceError::InvalidHeader { line: 1, detail: format!("missing `{name}` header") })
}

#[derive(Default)]
struct ParsedHeaders {
  version: Option<u32>,
  property: Option<String>,
  seed: Option<u64>,
  original_len: Option<usize>,
  minimal_len: Option<usize>,
  failure: Option<String>,
}

impl ParsedHeaders {
  fn apply_line(&mut self, line_number: usize, line: &str) -> Result<(), PersistenceError> {
    let Some((key, value)) = line.split_once(": ") else {
      return Err(PersistenceError::InvalidHeader {
        line: line_number,
        detail: format!("expected `key: value`, got `{line}`"),
      });
    };
    match key {
      | "format-version" => {
        let parsed = value.trim().parse::<u32>().map_err(|err| PersistenceError::InvalidHeader {
          line: line_number,
          detail: format!("invalid format-version `{value}`: {err}"),
        })?;
        self.version = Some(parsed);
      },
      | "property" => self.property = Some(unescape_header_value(value, line_number)?),
      | "seed" => self.seed = Some(parse_seed(value, line_number)?),
      | "original-len" => self.original_len = Some(parse_usize(value, "original-len", line_number)?),
      | "minimal-len" => self.minimal_len = Some(parse_usize(value, "minimal-len", line_number)?),
      | "failure" => self.failure = Some(unescape_header_value(value, line_number)?),
      | other => {
        return Err(PersistenceError::InvalidHeader { line: line_number, detail: format!("unknown header `{other}`") });
      },
    }
    Ok(())
  }
}

fn temp_sibling_path(path: &Path) -> PathBuf {
  let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
  let pid = process::id();
  let file_name = path.file_name().and_then(|name| name.to_str()).unwrap_or("record");
  let tmp_name = format!(".{file_name}.{pid}.{seq}.tmp");
  match path.parent() {
    | Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
    | _ => PathBuf::from(tmp_name),
  }
}

impl<T> FailureRecord<T> {
  /// Current on-disk format version produced and accepted by [`FailureRecord`].
  pub const FORMAT_VERSION: u32 = CURRENT_VERSION;

  /// Creates a new failure record with the current format version.
  #[must_use]
  pub fn new(
    property: impl Into<String>,
    seed: u64,
    original_len: usize,
    failure: impl Into<String>,
    sequence: Vec<T>,
  ) -> Self {
    Self { version: CURRENT_VERSION, property: property.into(), seed, original_len, failure: failure.into(), sequence }
  }

  /// Returns the format version of this record.
  #[must_use]
  pub const fn version(&self) -> u32 {
    self.version
  }

  /// Returns the property name recorded for this failure.
  #[must_use]
  pub fn property(&self) -> &str {
    &self.property
  }

  /// Returns the fixed seed that discovered the original failure.
  #[must_use]
  pub const fn seed(&self) -> u64 {
    self.seed
  }

  /// Returns the sequence length before shrinking.
  #[must_use]
  pub const fn original_len(&self) -> usize {
    self.original_len
  }

  /// Returns the failure message captured for the minimal sequence.
  #[must_use]
  pub fn failure(&self) -> &str {
    &self.failure
  }

  /// Returns the minimal failing sequence.
  #[must_use]
  pub fn sequence(&self) -> &[T] {
    &self.sequence
  }
}

impl<T: SequenceCodec> FailureRecord<T> {
  /// Encodes this record into a deterministic, human-readable text format.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceError::InvalidLine`] if any item's encoded line contains
  /// an embedded `\n` or `\r`.
  pub fn encode(&self) -> Result<String, PersistenceError> {
    let mut out = format!(
      "format-version: {}\nproperty: {}\nseed: {:#018x}\noriginal-len: {}\nminimal-len: {}\nfailure: {}\n{SEPARATOR}\n",
      self.version,
      escape_header_value(&self.property),
      self.seed,
      self.original_len,
      self.sequence.len(),
      escape_header_value(&self.failure),
    );
    for (index, item) in self.sequence.iter().enumerate() {
      let encoded = item.encode_line();
      if encoded.contains('\n') || encoded.contains('\r') {
        return Err(PersistenceError::InvalidLine {
          line: index + 1,
          detail: "encoded sequence item must not contain newline or carriage-return characters".to_owned(),
        });
      }
      out.push_str(&encoded);
      out.push('\n');
    }
    Ok(out)
  }

  /// Decodes a failure record previously produced by [`Self::encode`].
  ///
  /// # Errors
  ///
  /// Returns a [`PersistenceError`] if headers are malformed, the format version is
  /// unsupported, the separator is missing, a sequence item fails to decode, or the
  /// item count disagrees with `minimal-len`.
  pub fn decode(text: &str) -> Result<Self, PersistenceError> {
    let mut headers = ParsedHeaders::default();
    let mut lines = text.lines().enumerate();
    let mut saw_separator = false;
    for (index, line) in &mut lines {
      if line == SEPARATOR {
        saw_separator = true;
        break;
      }
      headers.apply_line(index + 1, line)?;
    }
    if !saw_separator {
      return Err(PersistenceError::MissingSeparator);
    }
    let version = require_field(headers.version, "format-version")?;
    if version != CURRENT_VERSION {
      return Err(PersistenceError::UnsupportedVersion { found: version, expected: CURRENT_VERSION });
    }
    let property = require_field(headers.property, "property")?;
    let seed = require_field(headers.seed, "seed")?;
    let original_len = require_field(headers.original_len, "original-len")?;
    let minimal_len = require_field(headers.minimal_len, "minimal-len")?;
    let failure = require_field(headers.failure, "failure")?;

    let mut sequence = Vec::with_capacity(minimal_len);
    for (index, line) in lines {
      let decoded = T::decode_line(line).map_err(|detail| PersistenceError::InvalidLine { line: index + 1, detail })?;
      sequence.push(decoded);
    }
    if sequence.len() != minimal_len {
      return Err(PersistenceError::LengthMismatch { declared: minimal_len, actual: sequence.len() });
    }
    Ok(Self { version, property, seed, original_len, failure, sequence })
  }

  /// Writes this record atomically to `path`, creating parent directories when needed.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceError`] if encoding fails or filesystem operations fail.
  pub fn write_to_path(&self, path: &Path) -> Result<(), PersistenceError> {
    let encoded = self.encode()?;
    if let Some(parent) = path.parent() {
      if !parent.as_os_str().is_empty() {
        fs::create_dir_all(parent)
          .map_err(|err| PersistenceError::Io { path: Some(parent.to_path_buf()), message: err.to_string() })?;
      }
    }
    let tmp = temp_sibling_path(path);
    fs::write(&tmp, encoded.as_bytes())
      .map_err(|err| PersistenceError::Io { path: Some(tmp.clone()), message: err.to_string() })?;
    if let Err(err) = fs::rename(&tmp, path) {
      drop(fs::remove_file(&tmp));
      return Err(PersistenceError::Io { path: Some(path.to_path_buf()), message: err.to_string() });
    }
    Ok(())
  }

  /// Reads and decodes a persisted failure record from `path`.
  ///
  /// # Errors
  ///
  /// Returns [`PersistenceError`] if the file cannot be read or its contents are invalid.
  pub fn read_from_path(path: &Path) -> Result<Self, PersistenceError> {
    let text = fs::read_to_string(path)
      .map_err(|err| PersistenceError::Io { path: Some(path.to_path_buf()), message: err.to_string() })?;
    Self::decode(&text)
  }
}
