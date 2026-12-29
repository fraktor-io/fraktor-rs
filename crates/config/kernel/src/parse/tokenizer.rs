// SPDX-License-Identifier: Apache-2.0

//! HOCON/JSON tokenizer delegating lexical decisions to `fraktor-config-domain`.

use alloc::{
  string::{String, ToString},
  vec,
};
use core::{iter::repeat_n, ops::Range};

use fraktor_config_domain::{
  literal::{FieldSeparator, KeywordPrefix, NumberShape, UnquotedRule},
  text::{BudgetError, CharClass, NestingBudget},
};
use fraktor_config_port::SourceSyntax;

use crate::{
  config_error::ConfigError,
  value::{decode_json_escape, ConfigPath, ConfigValue, Origin},
};

#[cfg(test)]
#[path = "tokenizer_test.rs"]
mod tests;

const INCLUDE: &str = "include";

pub(crate) type ItemSep = (bool, bool, Option<(u8, usize)>);

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TokenKind {
  Punct(u8),
  Null,
  Bool(bool),
  Number(ConfigValue),
  String(String),
  Unquoted(String),
  Substitution { path: ConfigPath, optional: bool, list_suffix: bool },
  Eof,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Token {
  pub(crate) kind: TokenKind,
  pub(crate) line: usize,
}

pub(crate) struct Tokenizer<'a> {
  input: &'a str,
  pos: usize,
  token_start: usize,
  line: usize,
  origin: Origin,
  budget: NestingBudget,
  syntax: SourceSyntax,
}

impl<'a> Tokenizer<'a> {
  pub(crate) fn new(input: &'a str, origin: Origin, budget: NestingBudget) -> Self {
    Self { input, pos: 0, token_start: 0, line: 1, origin, budget, syntax: SourceSyntax::Conf }
  }

  pub(crate) fn with_syntax(mut self, syntax: SourceSyntax) -> Self {
    self.syntax = syntax;
    self
  }

  /// Whether the document has the rules of [`SourceSyntax::Json`]. Triple quotes, the number forms `007`, `1.` and
  /// `-.5`, and the whitespace of HOCON are part of them, as in `config` 1.4.9 (#3637, #3640).
  pub(crate) fn is_json(&self) -> bool {
    self.syntax == SourceSyntax::Json
  }

  pub(crate) fn budget(&self) -> NestingBudget {
    self.budget
  }

  /// Goes on with what an included document has left of the budget.
  pub(crate) fn set_budget(&mut self, budget: NestingBudget) {
    self.budget = budget;
  }

  pub(crate) fn origin_at(&self, line: usize) -> Origin {
    self.origin.with_line(line).at_offset(self.token_start)
  }

  pub(crate) fn line(&self) -> usize {
    self.line
  }

  /// Byte range of the last scanned token in the document.
  pub(crate) fn token_span(&self) -> Range<usize> {
    self.token_start..self.pos
  }

  pub(crate) fn source(&self, span: Range<usize>) -> &str {
    &self.input[span]
  }

  /// Skips whitespace on the current line and returns `true` when another value follows on it.
  pub(crate) fn value_continues(&mut self) -> Result<bool, ConfigError> {
    self.skip_ws_and_comments(false)?;
    Ok(
      !self.is_json()
        && !matches!(self.input.as_bytes().get(self.pos), None | Some(b'\n' | b',' | b'}' | b']' | b':' | b'=')),
    )
  }

  pub(crate) fn step_depth(&mut self, line: usize, enter: bool) -> Result<(), ConfigError> {
    let next = if enter { self.budget.enter() } else { self.budget.leave() };
    self.budget = next.map_err(|e| self.budget_err(line, e))?;
    Ok(())
  }

  pub(crate) fn peek_byte_after_ws(&mut self) -> Result<Option<(u8, usize)>, ConfigError> {
    self.skip_ws_and_comments(true)?;
    Ok(self.input.as_bytes().get(self.pos).copied().map(|b| (b, self.line)))
  }

  pub(crate) fn consume_punct(&mut self, expected: u8) -> Result<usize, ConfigError> {
    let line = self.line;
    self.consume_budget(1, 1, line)?;
    debug_assert_eq!(self.input.as_bytes().get(self.pos).copied(), Some(expected));
    self.pos += 1;
    Ok(line)
  }

  pub(crate) fn consume_item_separator(&mut self) -> Result<ItemSep, ConfigError> {
    let (mut saw_comma, mut saw_newline) = (false, false);
    loop {
      if self.skip_ws_and_comments(true)? {
        saw_newline = true;
      }
      match self.input.as_bytes().get(self.pos).copied() {
        | Some(b) if FieldSeparator::classify_item_separator(b as u32) == FieldSeparator::Comma => {
          if saw_comma {
            return Err(self.err(self.line, "duplicate comma in container"));
          }
          self.consume_budget(1, 1, self.line)?;
          self.pos += 1;
          saw_comma = true;
        },
        | other => return Ok((saw_comma, saw_newline, other.map(|b| (b, self.line)))),
      }
    }
  }

  /// Whether an unquoted `include` is the whole first word of the key that comes next. JSON has no such statement.
  pub(crate) fn at_include(&self) -> bool {
    let rest = &self.input[self.pos..];
    !self.is_json()
      && rest.starts_with(INCLUDE)
      && UnquotedRule::scan(&rest.as_bytes()[..rest.len().min(INCLUDE.len() + 4)]) == INCLUDE.len()
  }

  /// Takes `text` when it comes next.
  pub(crate) fn take(&mut self, text: &str) -> Result<bool, ConfigError> {
    if !self.input[self.pos..].starts_with(text) {
      return Ok(false);
    }
    self.consume_budget(text.len() as u64, 1, self.line)?;
    self.pos += text.len();
    Ok(true)
  }

  /// Reads a JSON key, which is a single name whatever stands in the quotes.
  fn scan_json_key(&mut self) -> Result<(ConfigPath, usize), ConfigError> {
    let Token { kind: TokenKind::String(name), line } = self.next_token()? else {
      return Err(self.err(self.line, "expected a quoted key in a JSON document"));
    };
    let path = ConfigPath::from_segments(vec![name])?;
    Ok((path, line))
  }

  pub(crate) fn scan_key_path(&mut self) -> Result<(ConfigPath, usize), ConfigError> {
    if self.is_json() {
      return self.scan_json_key();
    }
    let key_line = self.line;
    self.consume_budget(0, 1, key_line)?;
    let (start, bytes) = (self.pos, self.input.as_bytes());
    let mut mode: u8 = 0;
    while self.pos < bytes.len() {
      let b = bytes[self.pos];
      if matches!(mode, 0 | 4 | 8) {
        if is_key_stop(bytes, self.pos) {
          break;
        }
        if b != b'"' && b < 0x80 && CharClass::classify(b as u32).is_forbidden_in_unquoted() {
          return Err(self.err(self.line, "forbidden character in object key"));
        }
      } else if matches!(mode, 1..=3) && b < 0x20 {
        return Err(self.err(self.line, "unescaped control character in quoted key"));
      }
      let len = if b < 0x80 { 1 } else { self.input[self.pos..].chars().next().map_or(1, char::len_utf8) };
      self.consume_budget(len as u64, 0, self.line)?;
      if b == b'\n' {
        self.line += 1;
      }
      mode = step_key_quote_mode(mode, b);
      self.pos += len;
    }
    if !matches!(mode, 0 | 4 | 8) {
      return Err(self.err(key_line, "unclosed quoted key"));
    }
    ConfigPath::parse(&self.input[start..self.pos]).map(|path| (path, key_line)).map_err(|e| match e {
      | ConfigError::BadPath { reason, .. } => self.err(key_line, &reason),
      | other => other,
    })
  }

  pub(crate) fn next_token(&mut self) -> Result<Token, ConfigError> {
    self.skip_ws_and_comments(true)?;
    self.token_start = self.pos;
    if self.pos >= self.input.len() {
      return Ok(Token { kind: TokenKind::Eof, line: self.line });
    }
    let line = self.line;
    self.consume_budget(0, 1, line)?;
    let b = self.input.as_bytes()[self.pos];
    let kind = match b {
      | b'{' | b'}' | b'[' | b']' | b':' | b'=' | b',' => {
        self.consume_budget(1, 0, line)?;
        self.pos += 1;
        TokenKind::Punct(b)
      },
      | b'"' if self.input[self.pos..].starts_with("\"\"\"") => self.scan_triple_quoted_string(line)?,
      | b'"' => self.scan_string(line)?,
      | b'$' if !self.is_json() && self.input.as_bytes().get(self.pos + 1) == Some(&b'{') => {
        self.scan_substitution(line)?
      },
      | _ if NumberShape::is_number_start(b) => self.scan_number(line)?,
      | _ => self.scan_keyword_or_unquoted(line)?,
    };
    Ok(Token { kind, line })
  }

  fn remaining_bytes(&self) -> usize {
    let rem = self.budget.max_bytes().saturating_sub(self.budget.bytes());
    usize::try_from(rem).unwrap_or(usize::MAX)
  }

  fn consume_budget(&mut self, bytes: u64, tokens: u64, line: usize) -> Result<(), ConfigError> {
    self.budget = self.budget.consume(bytes, tokens).map_err(|e| self.budget_err(line, e))?;
    Ok(())
  }

  fn skip_ws_and_comments(&mut self, skip_newlines: bool) -> Result<bool, ConfigError> {
    let (bytes, mut saw_newline) = (self.input.as_bytes(), false);
    while self.pos < bytes.len() {
      let b = bytes[self.pos];
      if !self.is_json() && (b == b'#' || (b == b'/' && bytes.get(self.pos + 1) == Some(&b'/'))) {
        self.skip_line_comment()?;
        continue;
      }
      if FieldSeparator::classify_item_separator(b as u32) == FieldSeparator::Newline {
        if !skip_newlines {
          break;
        }
        self.consume_budget(1, 0, self.line)?;
        self.line += 1;
        self.pos += 1;
        saw_newline = true;
        continue;
      }
      let (cp, len) = decode_char_at(self.input, self.pos);
      if !matches!(CharClass::classify(cp), CharClass::Whitespace) {
        break;
      }
      self.consume_budget(len as u64, 0, self.line)?;
      self.pos += len;
    }
    Ok(saw_newline)
  }

  fn skip_line_comment(&mut self) -> Result<(), ConfigError> {
    let bytes = self.input.as_bytes();
    while self.pos < bytes.len() && bytes[self.pos] != b'\n' {
      self.consume_budget(1, 0, self.line)?;
      self.pos += 1;
    }
    Ok(())
  }

  fn scan_string(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let (bytes, mut out) = (self.input.as_bytes(), String::new());
    self.consume_budget(1, 0, line)?;
    self.pos += 1;
    while self.pos < bytes.len() {
      if self.remaining_bytes() == 0 {
        return Err(self.budget_err(line, BudgetError::BytesExceeded));
      }
      match bytes[self.pos] {
        | b'"' => {
          self.consume_budget(1, 0, line)?;
          self.pos += 1;
          return Ok(TokenKind::String(out));
        },
        | b'\\' => {
          let (ch, len) = decode_json_escape(&bytes[self.pos..]).map_err(|r| self.err(line, r))?;
          self.consume_budget(len as u64, 0, line)?;
          out.push(ch);
          self.pos += len;
        },
        | b if b < 0x20 => return Err(self.err(self.line, "unescaped control character in JSON string")),
        | _ => {
          let ch = self.input[self.pos..].chars().next().unwrap_or('\0');
          let len = ch.len_utf8();
          self.consume_budget(len as u64, 0, line)?;
          out.push(ch);
          self.pos += len;
        },
      }
    }
    Err(self.err(line, "unclosed JSON string literal"))
  }

  fn scan_triple_quoted_string(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let (bytes, mut out) = (self.input.as_bytes(), String::new());
    self.consume_budget(3, 0, line)?;
    self.pos += 3;
    while self.pos < bytes.len() {
      if bytes[self.pos] == b'"' {
        let run = self.consume_quote_run(line)?;
        let emit = if run >= 3 { run - 3 } else { run };
        out.extend(repeat_n('"', emit));
        if run >= 3 {
          return Ok(TokenKind::String(out));
        }
        continue;
      }
      let ch = self.input[self.pos..].chars().next().unwrap_or('\0');
      let len = ch.len_utf8();
      self.consume_budget(len as u64, 0, line)?;
      if ch == '\n' {
        self.line += 1;
      }
      out.push(ch);
      self.pos += len;
    }
    Err(self.err(line, "unclosed triple-quoted string literal"))
  }

  fn consume_quote_run(&mut self, line: usize) -> Result<usize, ConfigError> {
    let bytes = self.input.as_bytes();
    let mut run = 0usize;
    while self.pos < bytes.len() && bytes[self.pos] == b'"' {
      self.consume_budget(1, 0, line)?;
      self.pos += 1;
      run += 1;
    }
    Ok(run)
  }

  fn scan_substitution(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let bytes = self.input.as_bytes();
    if bytes.get(self.pos + 1) != Some(&b'{') {
      return Err(self.err(line, "expected '{' after '$' in substitution"));
    }
    self.consume_budget(2, 0, line)?;
    self.pos += 2;
    let optional = if bytes.get(self.pos) == Some(&b'?') {
      self.consume_budget(1, 0, line)?;
      self.pos += 1;
      true
    } else {
      false
    };
    let path_start = self.pos;
    let mut mode: u8 = 0;
    while self.pos < bytes.len() {
      let b = bytes[self.pos];
      if matches!(mode, 0 | 4 | 8) {
        if b == b'}' {
          let path_end = self.pos;
          self.consume_budget(1, 0, line)?;
          self.pos += 1;
          let (path_text, list_suffix) = split_list_suffix(&self.input[path_start..path_end]);
          let path = ConfigPath::parse(path_text).map_err(|e| match e {
            | ConfigError::BadPath { reason, .. } => self.err(line, &reason),
            | other => other,
          })?;
          return Ok(TokenKind::Substitution { path, optional, list_suffix });
        }
        if b == b'\n' {
          return Err(self.err(line, "unclosed substitution before newline"));
        }
      } else if matches!(mode, 1..=3) && b < 0x20 {
        return Err(self.err(self.line, "unescaped control character in quoted substitution path"));
      }
      let len = if b < 0x80 { 1 } else { self.input[self.pos..].chars().next().map_or(1, char::len_utf8) };
      self.consume_budget(len as u64, 0, self.line)?;
      if b == b'\n' {
        self.line += 1;
      }
      mode = step_key_quote_mode(mode, b);
      self.pos += len;
    }
    Err(self.err(line, "unclosed substitution: missing '}'"))
  }

  fn scan_number(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let (input, start) = (self.input, self.pos);
    while input.as_bytes().get(self.pos).copied().is_some_and(is_number_byte) {
      self.consume_budget(1, 0, line)?;
      self.pos += 1;
    }
    let slice = &input[start..self.pos];
    match ConfigValue::from_number_text(slice, self.origin_at(line)) {
      | Some(number) => Ok(TokenKind::Number(number)),
      | None if self.is_json() || slice.contains('+') => Err(self.err(line, "invalid number")),
      | None => Ok(TokenKind::Unquoted(slice.to_string())),
    }
  }

  fn scan_keyword_or_unquoted(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let remaining = self.remaining_bytes();
    if remaining == 0 {
      return Err(self.budget_err(line, BudgetError::BytesExceeded));
    }
    let rest_str = &self.input[self.pos..];
    let kw_kind = match KeywordPrefix::detect(rest_str.as_bytes()) {
      | KeywordPrefix::True => Some((KeywordPrefix::True, TokenKind::Bool(true))),
      | KeywordPrefix::False => Some((KeywordPrefix::False, TokenKind::Bool(false))),
      | KeywordPrefix::Null => Some((KeywordPrefix::Null, TokenKind::Null)),
      | KeywordPrefix::None => None,
    };
    if let Some((kw, kind)) = kw_kind {
      let len = kw.consumed_len();
      self.consume_budget(len as u64, 0, line)?;
      self.pos += len;
      return Ok(kind);
    }
    if self.is_json() {
      return Err(self.err(line, "text without quotes in a JSON document"));
    }
    let bounded = bounded_utf8_prefix(rest_str, remaining);
    if !UnquotedRule::can_start(bounded.as_bytes()) {
      return Err(self.err(line, "unexpected reserved character in HOCON document"));
    }
    self.scan_unquoted(line, bounded)
  }

  fn scan_unquoted(&mut self, line: usize, first_bounded: &str) -> Result<TokenKind, ConfigError> {
    let start = self.pos;
    let first_len = UnquotedRule::scan(first_bounded.as_bytes());
    if first_len > self.remaining_bytes() {
      return Err(self.budget_err(line, BudgetError::BytesExceeded));
    }
    self.consume_budget(first_len as u64, 0, line)?;
    self.pos += first_len;
    while let Some(next_end) = self.probe_unquoted_continuation(line)? {
      let delta = next_end - self.pos;
      self.consume_budget(delta as u64, 0, line)?;
      self.pos = next_end;
    }
    Ok(TokenKind::Unquoted(self.input[start..self.pos].to_string()))
  }

  fn probe_unquoted_continuation(&self, line: usize) -> Result<Option<usize>, ConfigError> {
    let (bytes, remaining) = (self.input.as_bytes(), self.remaining_bytes());
    let ws_end = self.probe_horizontal_ws(line, remaining)?;
    if ws_end == self.pos || ws_end >= bytes.len() || self.input[ws_end..].starts_with("//") {
      return Ok(None);
    }
    let (next_cp, _) = decode_char_at(self.input, ws_end);
    if !UnquotedRule::can_continue_code_point(next_cp) {
      return Ok(None);
    }
    let mut probe = ws_end;
    while probe < bytes.len() && !self.input[probe..].starts_with("//") {
      let (cp, len) = decode_char_at(self.input, probe);
      if !UnquotedRule::can_continue_code_point(cp) {
        break;
      }
      probe += len;
      if probe - self.pos > remaining {
        return Err(self.budget_err(line, BudgetError::BytesExceeded));
      }
    }
    Ok(Some(probe))
  }

  fn probe_horizontal_ws(&self, line: usize, remaining: usize) -> Result<usize, ConfigError> {
    let bytes = self.input.as_bytes();
    let mut probe = self.pos;
    while probe < bytes.len() {
      let (cp, len) = decode_char_at(self.input, probe);
      if !matches!(CharClass::classify(cp), CharClass::Whitespace) {
        break;
      }
      probe += len;
      if probe - self.pos > remaining {
        return Err(self.budget_err(line, BudgetError::BytesExceeded));
      }
    }
    Ok(probe)
  }

  pub(crate) fn err(&self, line: usize, reason: &str) -> ConfigError {
    ConfigError::Parse { origin: self.origin.with_line(line), reason: reason.to_string() }
  }

  fn budget_err(&self, line: usize, err: BudgetError) -> ConfigError {
    let msg = match err {
      | BudgetError::DepthExceeded => "nesting depth limit exceeded",
      | BudgetError::DepthUnderflow => "nesting depth underflow",
      | BudgetError::BytesExceeded => "document byte limit exceeded",
      | BudgetError::TokensExceeded => "document token limit exceeded",
    };
    self.err(line, msg)
  }
}

fn is_key_stop(bytes: &[u8], pos: usize) -> bool {
  let b = bytes[pos];
  let next = bytes.get(pos + 1);
  matches!(b, b':' | b'=' | b'{' | b'\n' | b'#')
    || (b == b'/' && next == Some(&b'/'))
    || (b == b'+' && next == Some(&b'='))
}

fn step_key_quote_mode(mode: u8, b: u8) -> u8 {
  match (b == b'"', mode) {
    | (true, 0) => 1,
    | (true, 1) => 4,
    | (true, 2) => 0,
    | (true, 3) => 2,
    | (true, 4) => 5,
    | (true, 5) => 6,
    | (true, 6) => 7,
    | (true, 7 | 8) => 8,
    | (false, 1 | 2) => {
      if b == b'\\' {
        3
      } else {
        2
      }
    },
    | (false, 3) => 2,
    | (false, 5..=7) => 5,
    | _ => 0,
  }
}

fn bounded_utf8_prefix(rest: &str, remaining: usize) -> &str {
  let mut limit = remaining.saturating_add(4).min(rest.len());
  while limit < rest.len() && !rest.is_char_boundary(limit) {
    limit += 1;
  }
  &rest[..limit]
}

fn decode_char_at(input: &str, pos: usize) -> (u32, usize) {
  let b = input.as_bytes()[pos];
  if b < 0x80 {
    (b as u32, 1)
  } else {
    let ch = input[pos..].chars().next().unwrap_or('\0');
    (ch as u32, ch.len_utf8())
  }
}

fn is_number_byte(byte: u8) -> bool {
  matches!(byte, b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E')
}

/// Splits the suffix `[]`, which asks for a list from the environment (`HOCON.md:893-915`), off the text in `${...}`.
fn split_list_suffix(text: &str) -> (&str, bool) {
  let trimmed = text.trim_end_matches(|ch: char| matches!(CharClass::classify(ch as u32), CharClass::Whitespace));
  trimmed.strip_suffix("[]").map_or((text, false), |path| (path, true))
}
