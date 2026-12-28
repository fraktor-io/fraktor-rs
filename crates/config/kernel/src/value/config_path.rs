// SPDX-License-Identifier: Apache-2.0

//! Owned configuration path parsed through `fraktor_config_kernel_domain::text::PathExpr`.

use alloc::{
  string::{String, ToString},
  vec::Vec,
};
use core::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_config_kernel_domain::text::{CharClass, PathError, PathExpr, SegmentSpan};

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
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when `text` is not a valid path expression.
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
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when `segments` is empty or longer than [`PathExpr::MAX_DEPTH`].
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
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::BadPath`] when the joined path is longer than [`PathExpr::MAX_DEPTH`].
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
    render_path_segments(&self.segments)
  }

  /// Quotes and escapes `text` as a double-quoted JSON/HOCON string literal.
  pub fn quote_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len().saturating_add(2));
    write_json_string(text, &mut out);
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

pub(crate) fn parse_lookup_segments(text: &str) -> Result<Vec<String>, ConfigError> {
  let bytes = text.as_bytes();
  if bytes.is_empty() {
    return Err(path_error(text, PathError::EmptySegment));
  }
  let mut segments = Vec::new();
  let mut pos = 0;
  loop {
    let span = PathExpr::next_segment(bytes, pos).map_err(|err| path_error(text, err))?;
    segments.push(decode_segment(&text[span.start()..span.end()], text)?);
    let end = span.end();
    if end >= bytes.len() {
      return Ok(segments);
    }
    pos = end + 1;
    if pos >= bytes.len() {
      return Err(path_error(text, PathError::EmptySegment));
    }
  }
}

pub(crate) fn render_path_segments(segments: &[String]) -> String {
  let mut out = String::new();
  for (idx, seg) in segments.iter().enumerate() {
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

fn needs_quotes(seg: &str) -> bool {
  seg.is_empty()
    || seg.contains('.')
    || seg.contains("//")
    || seg.chars().any(|ch| !CharClass::classify(ch as u32).can_appear_in_unquoted())
}

fn decode_segment(raw: &str, full: &str) -> Result<String, ConfigError> {
  let trimmed = raw.trim_matches(|ch: char| matches!(CharClass::classify(ch as u32), CharClass::Whitespace));
  if trimmed.is_empty() {
    return Err(bad_path(full, "empty path segment"));
  }
  let (bytes, mut pos, mut out) = (trimmed.as_bytes(), 0, String::with_capacity(trimmed.len()));
  while pos < bytes.len() {
    if trimmed[pos..].starts_with("\"\"\"") {
      pos += decode_triple_quoted(&trimmed[pos..], full, &mut out)?;
    } else if bytes[pos] == b'"' {
      pos += decode_double_quoted(&trimmed[pos..], full, &mut out)?;
    } else {
      pos += decode_unquoted_char(&trimmed[pos..], full, &mut out)?;
    }
  }
  Ok(out)
}

fn decode_triple_quoted(rest: &str, full: &str, out: &mut String) -> Result<usize, ConfigError> {
  let (bytes, mut i) = (rest.as_bytes(), 3);
  while i < bytes.len() {
    if bytes[i] == b'"' {
      let run_start = i;
      while i < bytes.len() && bytes[i] == b'"' {
        i += 1;
      }
      if i - run_start >= 3 {
        out.push_str(&rest[3..i - 3]);
        return Ok(i);
      }
    } else {
      i += 1;
    }
  }
  Err(bad_path(full, "unclosed triple-quoted segment in path"))
}

fn decode_double_quoted(rest: &str, full: &str, out: &mut String) -> Result<usize, ConfigError> {
  let (bytes, mut i) = (rest.as_bytes(), 1);
  while i < bytes.len() {
    match bytes[i] {
      | b'"' => return Ok(i + 1),
      | b'\\' => {
        let (ch, len) = decode_json_escape(&bytes[i..]).map_err(|r| bad_path(full, r))?;
        out.push(ch);
        i += len;
      },
      | b if b < 0x20 => return Err(bad_path(full, "unescaped control character in path")),
      | _ => {
        let ch = rest[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
      },
    }
  }
  Err(bad_path(full, "unclosed quoted segment in path"))
}

fn decode_unquoted_char(rest: &str, full: &str, out: &mut String) -> Result<usize, ConfigError> {
  if rest.starts_with("//") {
    return Err(bad_path(full, "comment sequence in unquoted path segment"));
  }
  let ch = rest.chars().next().unwrap_or('\0');
  match CharClass::classify(ch as u32) {
    | CharClass::Ordinary | CharClass::Whitespace => {
      out.push(ch);
      Ok(ch.len_utf8())
    },
    | CharClass::Newline => Err(bad_path(full, "newline in unquoted path segment")),
    | CharClass::ForbiddenInUnquoted => Err(bad_path(full, "forbidden character in unquoted path segment")),
  }
}
