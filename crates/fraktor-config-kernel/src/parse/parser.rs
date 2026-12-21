// SPDX-License-Identifier: Apache-2.0

//! Iterative stack-based RFC 8259 JSON object parser bounded by [`NestingBudget`].

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_config_domain::text::NestingBudget;

use crate::{
  config_error::ConfigError,
  parse::tokenizer::{Token, TokenKind, Tokenizer},
  value::{ConfigObject, ConfigValue, Origin},
};

enum Frame {
  Object { origin: Origin, entries: BTreeMap<String, ConfigValue>, pending_key: Option<String> },
  Array { origin: Origin, items: Vec<ConfigValue> },
}

enum State {
  ObjectKeyOrEnd,
  ObjectKey,
  ArrayValueOrEnd,
  ExpectValue,
  AfterValue,
}

pub(crate) fn parse_json_object(
  input: &str,
  description: &str,
  budget: NestingBudget,
) -> Result<ConfigObject, ConfigError> {
  let mut p = JsonParser {
    tokenizer: Tokenizer::new(input, Origin::new(description, 1), budget),
    stack: Vec::new(),
    completed: None,
  };
  p.parse_root()
}

struct JsonParser<'a> {
  tokenizer: Tokenizer<'a>,
  stack: Vec<Frame>,
  completed: Option<ConfigObject>,
}

impl JsonParser<'_> {
  fn parse_root(&mut self) -> Result<ConfigObject, ConfigError> {
    let first = self.tokenizer.next_token()?;
    if !matches!(first.kind, TokenKind::Punct(b'{')) {
      return Err(self.err(first.line, "expected JSON object starting with '{'"));
    }
    let mut state = self.open_object(first.line)?;
    while !self.stack.is_empty() {
      let tok = self.tokenizer.next_token()?;
      state = match state {
        | State::ObjectKeyOrEnd if matches!(tok.kind, TokenKind::Punct(b'}')) => self.close_top(tok.line)?,
        | State::ObjectKeyOrEnd | State::ObjectKey => self.step_key(tok)?,
        | State::ArrayValueOrEnd if matches!(tok.kind, TokenKind::Punct(b']')) => self.close_top(tok.line)?,
        | State::ArrayValueOrEnd | State::ExpectValue => self.step_value(tok)?,
        | State::AfterValue => self.step_after(tok)?,
      };
    }
    let eof = self.tokenizer.next_token()?;
    if !matches!(eof.kind, TokenKind::Eof) {
      return Err(self.err(eof.line, "unexpected trailing tokens after JSON root object"));
    }
    self.completed.take().ok_or_else(|| self.err(eof.line, "missing JSON root object"))
  }

  fn open_object(&mut self, line: usize) -> Result<State, ConfigError> {
    self.tokenizer.step_depth(line, true)?;
    let origin = self.tokenizer.origin_at(line);
    self.stack.push(Frame::Object { origin, entries: BTreeMap::new(), pending_key: None });
    Ok(State::ObjectKeyOrEnd)
  }

  fn step_key(&mut self, tok: Token) -> Result<State, ConfigError> {
    let TokenKind::String(key) = tok.kind else {
      return Err(self.err(tok.line, "expected JSON string key"));
    };
    let colon = self.tokenizer.next_token()?;
    if !matches!(colon.kind, TokenKind::Punct(b':')) {
      return Err(self.err(colon.line, "expected ':' after JSON object key"));
    }
    if let Some(Frame::Object { pending_key, .. }) = self.stack.last_mut() {
      *pending_key = Some(key);
    }
    Ok(State::ExpectValue)
  }

  fn step_value(&mut self, tok: Token) -> Result<State, ConfigError> {
    let origin = self.tokenizer.origin_at(tok.line);
    let val = match tok.kind {
      | TokenKind::Punct(b'{') => return self.open_object(tok.line),
      | TokenKind::Punct(b'[') => {
        self.tokenizer.step_depth(tok.line, true)?;
        self.stack.push(Frame::Array { origin, items: Vec::new() });
        return Ok(State::ArrayValueOrEnd);
      },
      | TokenKind::Null => ConfigValue::Null(origin),
      | TokenKind::Bool(b) => ConfigValue::Bool(b, origin),
      | TokenKind::Int(n) => ConfigValue::Int(n, origin),
      | TokenKind::Double(d) => ConfigValue::Double(d, origin),
      | TokenKind::String(s) => ConfigValue::String(s, origin),
      | _ => return Err(self.err(tok.line, "expected JSON value")),
    };
    self.attach(val);
    Ok(State::AfterValue)
  }

  fn step_after(&mut self, tok: Token) -> Result<State, ConfigError> {
    match (self.stack.last(), tok.kind) {
      | (Some(Frame::Object { .. }), TokenKind::Punct(b',')) => Ok(State::ObjectKey),
      | (Some(Frame::Object { .. }), TokenKind::Punct(b'}')) | (Some(Frame::Array { .. }), TokenKind::Punct(b']')) => {
        self.close_top(tok.line)
      },
      | (Some(Frame::Array { .. }), TokenKind::Punct(b',')) => Ok(State::ExpectValue),
      | _ => Err(self.err(tok.line, "unexpected delimiter in JSON container")),
    }
  }

  fn close_top(&mut self, line: usize) -> Result<State, ConfigError> {
    self.tokenizer.step_depth(line, false)?;
    match self.stack.pop() {
      | Some(Frame::Object { origin, entries, .. }) => {
        let obj = ConfigObject::new(entries, origin);
        if self.stack.is_empty() {
          self.completed = Some(obj);
        } else {
          self.attach(ConfigValue::Object(obj));
        }
        Ok(State::AfterValue)
      },
      | Some(Frame::Array { origin, items }) => {
        self.attach(ConfigValue::List(items, origin));
        Ok(State::AfterValue)
      },
      | None => Err(self.err(line, "mismatched closing delimiter")),
    }
  }

  fn attach(&mut self, value: ConfigValue) {
    match self.stack.last_mut() {
      | Some(Frame::Object { entries, pending_key, .. }) => {
        if let Some(key) = pending_key.take() {
          entries.insert(key, value);
        }
      },
      | Some(Frame::Array { items, .. }) => items.push(value),
      | None => {},
    }
  }

  fn err(&self, line: usize, reason: &str) -> ConfigError {
    ConfigError::Parse { origin: self.tokenizer.origin_at(line), reason: reason.to_string() }
  }
}
