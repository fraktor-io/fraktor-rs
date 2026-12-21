// SPDX-License-Identifier: Apache-2.0

//! Owned configuration path parsed through `fraktor_config_domain::text::PathExpr`.

use alloc::{
  string::{String, ToString},
  vec::Vec,
};
use core::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_config_domain::text::{CharClass, PathError, PathExpr, SegmentSpan};

use crate::{
  config_error::ConfigError,
  value::config_value::{decode_json_escape, write_json_string},
};

/// Non-empty owned sequence of key segments (HOCON analogue: `Path`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConfigPath {
  segments: Vec<String>,
}

impl ConfigPath {
  /// Parses a dot-separated path expression using [`PathExpr::scan`].
  pub fn parse(text: &str) -> Result<Self, ConfigError> {
    let mut spans = [SegmentSpan::new(0, 0); PathExpr::MAX_DEPTH];
    let count = PathExpr::scan(text.as_bytes(), &mut spans).map_err(|err| path_error(text, err))?;
    let mut segments = Vec::with_capacity(count);
    for span in &spans[..count] {
      segments.push(decode_segment(&text[span.start()..span.end()], text)?);
    }
    Ok(Self { segments })
  }

  /// Builds a path from an explicit segment list, rejecting empty or over-deep lists.
  pub fn from_segments(segments: Vec<String>) -> Result<Self, ConfigError> {
    if segments.is_empty() {
      return Err(bad_path("", "path must contain at least one segment"));
    }
    if segments.len() > PathExpr::MAX_DEPTH {
      return Err(bad_path(&segments.join("."), "path depth exceeds maximum"));
    }
    Ok(Self { segments })
  }

  /// Returns the key segments in root-to-leaf order.
  pub fn segments(&self) -> &[String] {
    &self.segments
  }

  /// Returns the number of segments.
  pub fn len(&self) -> usize {
    self.segments.len()
  }

  /// Returns `true` when empty.
  pub fn is_empty(&self) -> bool {
    self.segments.is_empty()
  }

  /// Returns the final segment.
  pub fn last(&self) -> &str {
    self.segments.last().map_or("", String::as_str)
  }

  /// Returns the path without its final segment, or `None` for length 1.
  pub fn parent(&self) -> Option<Self> {
    (self.segments.len() > 1).then(|| Self { segments: self.segments[..self.segments.len() - 1].to_vec() })
  }

  /// Returns a new path with `prefix` placed ahead of `self`, rejecting depths above [`PathExpr::MAX_DEPTH`].
  pub fn prepend(&self, prefix: &Self) -> Result<Self, ConfigError> {
    let mut segments = Vec::with_capacity(prefix.segments.len().saturating_add(self.segments.len()));
    segments.extend(prefix.segments.iter().cloned());
    segments.extend(self.segments.iter().cloned());
    Self::from_segments(segments)
  }

  /// Returns `true` when `self` starts with every segment of `prefix`.
  pub fn starts_with(&self, prefix: &Self) -> bool {
    self.segments.starts_with(&prefix.segments)
  }

  /// Renders this path into a canonical expression that parses back identically.
  pub fn render(&self) -> String {
    let mut out = String::new();
    for (idx, seg) in self.segments.iter().enumerate() {
      if idx > 0 {
        out.push('.');
      }
      if needs_quotes(seg) {
        write_json_string(seg, &mut out);
      } else {
        out.push_str(seg);
      }
    }
    out
  }
}

impl Display for ConfigPath {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.render())
  }
}

fn bad_path(text: &str, reason: &str) -> ConfigError {
  ConfigError::BadPath { text: text.to_string(), reason: reason.to_string() }
}

fn path_error(text: &str, err: PathError) -> ConfigError {
  let msg = match err {
    | PathError::EmptySegment => "empty path segment",
    | PathError::UnclosedQuote => "unclosed quoted segment in path",
    | PathError::DepthExceeded => "path depth exceeds maximum",
  };
  bad_path(text, msg)
}

fn needs_quotes(seg: &str) -> bool {
  seg.is_empty()
    || seg.contains('.')
    || seg.contains("//")
    || seg.chars().any(|ch| !CharClass::classify(ch as u32).can_appear_in_unquoted())
}

fn decode_segment(raw: &str, full: &str) -> Result<String, ConfigError> {
  let trimmed = raw.trim_matches(|ch: char| CharClass::classify(ch as u32).is_hocon_whitespace());
  if trimmed.is_empty() {
    return Err(bad_path(full, "empty path segment"));
  }
  if let Some(inner) = trimmed.strip_prefix("\"\"\"").and_then(|s| s.strip_suffix("\"\"\"")) {
    return Ok(inner.to_string());
  }
  if let Some(inner) = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
    return decode_quoted_body(inner, full);
  }
  if trimmed.contains("//") || trimmed.chars().any(|c| !CharClass::classify(c as u32).can_appear_in_unquoted()) {
    return Err(bad_path(full, "forbidden character in unquoted path segment"));
  }
  Ok(trimmed.to_string())
}

fn decode_quoted_body(inner: &str, full: &str) -> Result<String, ConfigError> {
  let (bytes, mut pos, mut out) = (inner.as_bytes(), 0, String::with_capacity(inner.len()));
  while pos < bytes.len() {
    match bytes[pos] {
      | b'\\' => {
        let (ch, len) = decode_json_escape(&bytes[pos..]).map_err(|r| bad_path(full, r))?;
        out.push(ch);
        pos += len;
      },
      | b'"' => return Err(bad_path(full, "unescaped quote in path segment")),
      | b if b < 0x20 => return Err(bad_path(full, "unescaped control character in path")),
      | _ => {
        let ch = inner[pos..].chars().next().unwrap_or('\0');
        out.push(ch);
        pos += ch.len_utf8();
      },
    }
  }
  Ok(out)
}
