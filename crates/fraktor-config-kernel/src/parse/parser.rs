// SPDX-License-Identifier: Apache-2.0

//! Iterative stack-based HOCON core-syntax parser bounded by [`NestingBudget`].

use alloc::{
  collections::{btree_map::IntoIter, BTreeMap},
  string::{String, ToString},
  vec,
  vec::Vec,
};

use fraktor_config_domain::{literal::FieldSeparator, text::NestingBudget};

use crate::{
  config_error::ConfigError,
  parse::tokenizer::{Token, TokenKind, Tokenizer},
  value::{ConfigObject, ConfigPath, ConfigValue, Origin},
};

enum Frame {
  Object { origin: Origin, entries: BTreeMap<String, ConfigValue>, pending: Option<(ConfigPath, usize)>, braced: bool },
  Array { origin: Origin, items: Vec<ConfigValue> },
}

enum State {
  ObjectKeyOrEnd,
  ObjectKey,
  ArrayValueOrEnd,
  ExpectValue,
  AfterValue,
}

struct MergeFrame {
  entries: BTreeMap<String, ConfigValue>,
  origin: Origin,
  iter: IntoIter<String, ConfigValue>,
  pending_key: Option<String>,
}

pub(crate) fn parse_hocon_object(
  input: &str,
  description: &str,
  budget: NestingBudget,
) -> Result<ConfigObject, ConfigError> {
  match parse_hocon_value(input, description, budget)? {
    | ConfigValue::Object(obj) => Ok(obj),
    | other => Err(ConfigError::Parse {
      origin: other.origin().clone(),
      reason: "root configuration value must be an object".to_string(),
    }),
  }
}

pub(crate) fn parse_hocon_value(
  input: &str,
  description: &str,
  budget: NestingBudget,
) -> Result<ConfigValue, ConfigError> {
  let mut p = HoconParser {
    tokenizer: Tokenizer::new(input, Origin::new(description, 1), budget),
    stack: Vec::new(),
    completed: None,
  };
  p.parse_root()
}

struct HoconParser<'a> {
  tokenizer: Tokenizer<'a>,
  stack: Vec<Frame>,
  completed: Option<ConfigValue>,
}

impl HoconParser<'_> {
  fn parse_root(&mut self) -> Result<ConfigValue, ConfigError> {
    let mut state = match self.tokenizer.peek_byte_after_ws()? {
      | Some((b'{', _)) => {
        let line = self.tokenizer.consume_punct(b'{')?;
        self.open_object(line, true)?
      },
      | Some((b'[', _)) => {
        let line = self.tokenizer.consume_punct(b'[')?;
        self.open_array(line)?
      },
      | Some((_, line)) => self.open_object(line, false)?,
      | None => self.open_object(self.tokenizer.line(), false)?,
    };
    while !self.stack.is_empty() {
      state = match state {
        | State::ObjectKeyOrEnd => self.step_object_key(true)?,
        | State::ObjectKey => self.step_object_key(false)?,
        | State::ArrayValueOrEnd => self.step_array_value()?,
        | State::ExpectValue => {
          let tok = self.tokenizer.next_token()?;
          self.step_value(tok)?
        },
        | State::AfterValue => self.step_after()?,
      };
    }
    let eof = self.tokenizer.next_token()?;
    if !matches!(eof.kind, TokenKind::Eof) {
      return Err(self.err(eof.line, "unexpected trailing tokens after root document"));
    }
    self.completed.take().ok_or_else(|| self.err(eof.line, "missing root document value"))
  }

  fn open_object(&mut self, line: usize, braced: bool) -> Result<State, ConfigError> {
    self.tokenizer.step_depth(line, true)?;
    let origin = self.tokenizer.origin_at(line);
    self.stack.push(Frame::Object { origin, entries: BTreeMap::new(), pending: None, braced });
    Ok(State::ObjectKeyOrEnd)
  }

  fn open_array(&mut self, line: usize) -> Result<State, ConfigError> {
    self.tokenizer.step_depth(line, true)?;
    let origin = self.tokenizer.origin_at(line);
    self.stack.push(Frame::Array { origin, items: Vec::new() });
    Ok(State::ArrayValueOrEnd)
  }

  fn step_object_key(&mut self, allow_end: bool) -> Result<State, ConfigError> {
    let braced = matches!(self.stack.last(), Some(Frame::Object { braced: true, .. }));
    match self.tokenizer.peek_byte_after_ws()? {
      | None if !braced && allow_end => return self.close_top(self.tokenizer.line()),
      | None => return Err(self.err(self.tokenizer.line(), "unexpected end of input before '}'")),
      | Some((b'}', line)) if braced && allow_end => {
        self.tokenizer.consume_punct(b'}')?;
        return self.close_top(line);
      },
      | Some((b'}', line)) if !braced => return Err(self.err(line, "unexpected '}' in unbraced root object")),
      | Some((b'}', line)) => return Err(self.err(line, "unexpected '}' where object key was expected")),
      | Some(_) => {},
    }
    let (path, key_line) = self.tokenizer.scan_key_path()?;
    self.consume_key_value_separator(key_line)?;
    self.enter_path_depth(&path, key_line)?;
    if let Some(Frame::Object { pending, .. }) = self.stack.last_mut() {
      *pending = Some((path, key_line));
    }
    Ok(State::ExpectValue)
  }

  fn consume_key_value_separator(&mut self, key_line: usize) -> Result<(), ConfigError> {
    let Some((b, line)) = self.tokenizer.peek_byte_after_ws()? else {
      return Err(self.err(key_line, "expected ':', '=', or '{' after object key"));
    };
    match FieldSeparator::classify_key_value_separator(b) {
      | FieldSeparator::KeyValue => {
        self.tokenizer.consume_punct(b)?;
        Ok(())
      },
      | FieldSeparator::ImpliedBrace => Ok(()),
      | _ => Err(self.err(line, "expected ':', '=', or '{' after object key")),
    }
  }

  fn step_array_value(&mut self) -> Result<State, ConfigError> {
    match self.tokenizer.peek_byte_after_ws()? {
      | Some((b']', line)) => {
        self.tokenizer.consume_punct(b']')?;
        self.close_top(line)
      },
      | None => Err(self.err(self.tokenizer.line(), "unexpected end of input before ']'")),
      | Some(_) => {
        let tok = self.tokenizer.next_token()?;
        self.step_value(tok)
      },
    }
  }

  fn step_value(&mut self, tok: Token) -> Result<State, ConfigError> {
    let origin = self.tokenizer.origin_at(tok.line);
    let val = match tok.kind {
      | TokenKind::Punct(b'{') => return self.open_object(tok.line, true),
      | TokenKind::Punct(b'[') => return self.open_array(tok.line),
      | TokenKind::Null => ConfigValue::Null(origin),
      | TokenKind::Bool(b) => ConfigValue::Bool(b, origin),
      | TokenKind::Int(n) => ConfigValue::Int(n, origin),
      | TokenKind::Double(d) => ConfigValue::Double(d, origin),
      | TokenKind::String(s) => ConfigValue::String(s, origin),
      | _ => return Err(self.err(tok.line, "expected HOCON value")),
    };
    self.attach(val)?;
    Ok(State::AfterValue)
  }

  fn step_after(&mut self) -> Result<State, ConfigError> {
    let (saw_comma, saw_newline, next) = self.tokenizer.consume_item_separator()?;
    match (self.stack.last(), next) {
      | (Some(Frame::Object { braced: false, .. }), None) => self.close_top(self.tokenizer.line()),
      | (Some(Frame::Object { braced: false, .. }), Some((b'}', line))) => {
        Err(self.err(line, "unexpected '}' in unbraced root object"))
      },
      | (Some(Frame::Object { braced: true, .. }), Some((b'}', line))) => {
        self.tokenizer.consume_punct(b'}')?;
        self.close_top(line)
      },
      | (Some(Frame::Array { .. }), Some((b']', line))) => {
        self.tokenizer.consume_punct(b']')?;
        self.close_top(line)
      },
      | (Some(Frame::Object { braced: true, .. }), None) => {
        Err(self.err(self.tokenizer.line(), "unexpected end of input before '}'"))
      },
      | (Some(Frame::Array { .. }), None) => Err(self.err(self.tokenizer.line(), "unexpected end of input before ']'")),
      | (Some(Frame::Object { .. }), Some((_, line))) => {
        if !FieldSeparator::separates_fields(saw_comma, saw_newline) {
          return Err(self.err(line, "expected ',' or newline between object fields"));
        }
        Ok(State::ObjectKey)
      },
      | (Some(Frame::Array { .. }), Some((_, line))) => {
        if !FieldSeparator::separates_fields(saw_comma, saw_newline) {
          return Err(self.err(line, "expected ',' or newline between array elements"));
        }
        Ok(State::ExpectValue)
      },
      | (None, _) => Err(self.err(self.tokenizer.line(), "unexpected delimiter outside container")),
    }
  }

  fn close_top(&mut self, line: usize) -> Result<State, ConfigError> {
    self.tokenizer.step_depth(line, false)?;
    let value = match self.stack.pop() {
      | Some(Frame::Object { origin, entries, .. }) => ConfigValue::Object(ConfigObject::new(entries, origin)),
      | Some(Frame::Array { origin, items }) => ConfigValue::List(items, origin),
      | None => return Err(self.err(line, "mismatched closing delimiter")),
    };
    if self.stack.is_empty() {
      self.completed = Some(value);
    } else {
      self.attach(value)?;
    }
    Ok(State::AfterValue)
  }

  fn attach(&mut self, value: ConfigValue) -> Result<(), ConfigError> {
    let pending_info = match self.stack.last_mut() {
      | Some(Frame::Object { pending, .. }) => pending.take(),
      | Some(Frame::Array { items, .. }) => {
        items.push(value);
        return Ok(());
      },
      | None => return Ok(()),
    };
    if let Some((path, key_line)) = pending_info {
      self.leave_path_depth(&path, key_line)?;
      let origin = self.tokenizer.origin_at(key_line);
      if let Some(Frame::Object { entries, .. }) = self.stack.last_mut() {
        insert_path_value(entries, &path, value, &origin);
      }
    }
    Ok(())
  }

  fn enter_path_depth(&mut self, path: &ConfigPath, line: usize) -> Result<(), ConfigError> {
    for _ in 1..path.len() {
      self.tokenizer.step_depth(line, true)?;
    }
    Ok(())
  }

  fn leave_path_depth(&mut self, path: &ConfigPath, line: usize) -> Result<(), ConfigError> {
    for _ in 1..path.len() {
      self.tokenizer.step_depth(line, false)?;
    }
    Ok(())
  }

  fn err(&self, line: usize, reason: &str) -> ConfigError {
    ConfigError::Parse { origin: self.tokenizer.origin_at(line), reason: reason.to_string() }
  }
}

fn insert_path_value(
  entries: &mut BTreeMap<String, ConfigValue>,
  path: &ConfigPath,
  value: ConfigValue,
  origin: &Origin,
) {
  let segs = path.segments();
  let mut cur = value;
  for seg in segs[1..].iter().rev() {
    let mut map = BTreeMap::new();
    map.insert(seg.clone(), cur);
    cur = ConfigValue::Object(ConfigObject::new(map, origin.clone()));
  }
  merge_entry(entries, segs[0].clone(), cur);
}

fn merge_entry(entries: &mut BTreeMap<String, ConfigValue>, key: String, incoming: ConfigValue) {
  let both_objects = matches!((entries.get(&key), &incoming), (Some(ConfigValue::Object(_)), ConfigValue::Object(_)));
  if !both_objects {
    entries.insert(key, incoming);
    return;
  }
  let Some(ConfigValue::Object(existing)) = entries.remove(&key) else {
    entries.insert(key, incoming);
    return;
  };
  let ConfigValue::Object(incoming_obj) = incoming else {
    return;
  };
  entries.insert(key, ConfigValue::Object(merge_objects_iter(existing, incoming_obj)));
}

fn merge_objects_iter(existing: ConfigObject, incoming: ConfigObject) -> ConfigObject {
  let ((entries, origin), (inc_entries, _)) = (existing.into_parts(), incoming.into_parts());
  let mut stack = vec![MergeFrame { entries, origin, iter: inc_entries.into_iter(), pending_key: None }];
  loop {
    let Some(frame) = stack.last_mut() else {
      return ConfigObject::new(BTreeMap::new(), Origin::new("merge", 0));
    };
    let Some((k, incoming_val)) = frame.iter.next() else {
      let Some(done) = stack.pop() else {
        continue;
      };
      let merged = ConfigObject::new(done.entries, done.origin);
      let Some(parent) = stack.last_mut() else {
        return merged;
      };
      if let Some(pk) = parent.pending_key.take() {
        parent.entries.insert(pk, ConfigValue::Object(merged));
      }
      continue;
    };
    if let Some(next_frame) = step_merge_field(frame, k, incoming_val) {
      stack.push(next_frame);
    }
  }
}

fn step_merge_field(frame: &mut MergeFrame, key: String, incoming: ConfigValue) -> Option<MergeFrame> {
  if !matches!((frame.entries.get(&key), &incoming), (Some(ConfigValue::Object(_)), ConfigValue::Object(_))) {
    frame.entries.insert(key, incoming);
    return None;
  }
  let (Some(ConfigValue::Object(ext_obj)), ConfigValue::Object(inc_obj)) = (frame.entries.remove(&key), incoming)
  else {
    return None;
  };
  frame.pending_key = Some(key);
  let ((entries, origin), (next_inc, _)) = (ext_obj.into_parts(), inc_obj.into_parts());
  Some(MergeFrame { entries, origin, iter: next_inc.into_iter(), pending_key: None })
}
