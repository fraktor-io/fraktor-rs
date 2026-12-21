// SPDX-License-Identifier: Apache-2.0

//! JSON tokenizer delegating lexical decisions to `fraktor-config-domain`.

use alloc::string::{String, ToString};

use fraktor_config_domain::{
  literal::{KeywordPrefix, NumberShape},
  text::{BudgetError, CharClass, NestingBudget},
};

use crate::{
  config_error::ConfigError,
  value::{decode_json_escape, Origin},
};

#[cfg(test)]
#[path = "tokenizer_test.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TokenKind {
  Punct(u8),
  Null,
  Bool(bool),
  Int(i64),
  Double(f64),
  String(String),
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
  line: usize,
  origin: Origin,
  budget: NestingBudget,
}

impl<'a> Tokenizer<'a> {
  pub(crate) fn new(input: &'a str, origin: Origin, budget: NestingBudget) -> Self {
    Self { input, pos: 0, line: 1, origin, budget }
  }

  pub(crate) fn origin_at(&self, line: usize) -> Origin {
    self.origin.with_line(line)
  }

  pub(crate) fn step_depth(&mut self, line: usize, enter: bool) -> Result<(), ConfigError> {
    let next = if enter { self.budget.enter() } else { self.budget.leave() };
    self.budget = next.map_err(|e| self.budget_err(line, e))?;
    Ok(())
  }

  pub(crate) fn next_token(&mut self) -> Result<Token, ConfigError> {
    self.skip_ws()?;
    if self.pos >= self.input.len() {
      return Ok(Token { kind: TokenKind::Eof, line: self.line });
    }
    let (start, line, b) = (self.pos, self.line, self.input.as_bytes()[self.pos]);
    let kind = match b {
      | b'{' | b'}' | b'[' | b']' | b':' | b',' => {
        self.pos += 1;
        TokenKind::Punct(b)
      },
      | b'"' => self.scan_string(line)?,
      | _ if NumberShape::is_number_start(b) => self.scan_number(line)?,
      | _ => self.scan_keyword(line)?,
    };
    self.budget = self.budget.consume((self.pos - start) as u64, 1).map_err(|e| self.budget_err(line, e))?;
    Ok(Token { kind, line })
  }

  fn skip_ws(&mut self) -> Result<(), ConfigError> {
    let (start, bytes) = (self.pos, self.input.as_bytes());
    while self.pos < bytes.len() && matches!(bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n') {
      if CharClass::classify(bytes[self.pos] as u32).is_newline() {
        self.line += 1;
      }
      self.pos += 1;
    }
    if self.pos > start {
      self.budget = self.budget.consume((self.pos - start) as u64, 0).map_err(|e| self.budget_err(self.line, e))?;
    }
    Ok(())
  }

  fn scan_string(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let (bytes, mut out) = (self.input.as_bytes(), String::new());
    self.pos += 1;
    while self.pos < bytes.len() {
      match bytes[self.pos] {
        | b'"' => {
          self.pos += 1;
          return Ok(TokenKind::String(out));
        },
        | b'\\' => {
          let (ch, len) = decode_json_escape(&bytes[self.pos..]).map_err(|r| self.err(line, r))?;
          out.push(ch);
          self.pos += len;
        },
        | b if b < 0x20 => return Err(self.err(self.line, "unescaped control character in JSON string")),
        | _ => {
          let ch = self.input[self.pos..].chars().next().unwrap_or('\0');
          out.push(ch);
          self.pos += ch.len_utf8();
        },
      }
    }
    Err(self.err(line, "unclosed JSON string literal"))
  }

  fn scan_number(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let (len, is_int) = match NumberShape::scan(&self.input.as_bytes()[self.pos..]) {
      | NumberShape::Integer(n) => (n, true),
      | NumberShape::Decimal(n) => (n, false),
      | _ => return Err(self.err(line, "invalid JSON number")),
    };
    let end = self.pos + len;
    if !is_delim(self.input.as_bytes().get(end).copied()) {
      return Err(self.err(line, "unexpected character after JSON number"));
    }
    let slice = &self.input[self.pos..end];
    self.pos = end;
    if is_int {
      if let Ok(v) = slice.parse::<i64>() {
        return Ok(TokenKind::Int(v));
      }
    }
    let v = slice.parse::<f64>().map_err(|_| self.err(line, "invalid floating-point number"))?;
    if v.is_finite() {
      Ok(TokenKind::Double(v))
    } else {
      Err(self.err(line, "number out of finite f64 range"))
    }
  }

  fn scan_keyword(&mut self, line: usize) -> Result<TokenKind, ConfigError> {
    let rest = &self.input.as_bytes()[self.pos..];
    let (kw, kind) = match KeywordPrefix::detect(rest) {
      | KeywordPrefix::True => (KeywordPrefix::True, TokenKind::Bool(true)),
      | KeywordPrefix::False => (KeywordPrefix::False, TokenKind::Bool(false)),
      | KeywordPrefix::Null => (KeywordPrefix::Null, TokenKind::Null),
      | KeywordPrefix::None => return Err(self.err(line, "unexpected token in JSON document")),
    };
    let len = kw.consumed_len();
    if !is_delim(rest.get(len).copied()) {
      return Err(self.err(line, "unexpected token in JSON document"));
    }
    self.pos += len;
    Ok(kind)
  }

  fn err(&self, line: usize, reason: &str) -> ConfigError {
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

fn is_delim(next: Option<u8>) -> bool {
  matches!(next, None | Some(b' ' | b'\t' | b'\r' | b'\n' | b',' | b']' | b'}'))
}
