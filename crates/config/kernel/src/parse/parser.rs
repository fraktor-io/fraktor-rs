// SPDX-License-Identifier: Apache-2.0

//! Iterative stack-based HOCON core-syntax parser bounded by [`NestingBudget`].

use alloc::{
  collections::{btree_map::IntoIter as MapIntoIter, BTreeMap},
  string::{String, ToString},
  vec,
  vec::{IntoIter as VecIntoIter, Vec},
};
use core::ops::Range;

use fraktor_config_domain::{
  concat::{ConcatDecision, ConcatKind, IndexKey},
  literal::FieldSeparator,
  text::NestingBudget,
};

use crate::{
  config_error::ConfigError,
  parse::tokenizer::{Token, TokenKind, Tokenizer},
  value::{
    delay_merge, indexed_values, render_path_segments, ConcatPart, ConfigObject, ConfigPath, ConfigValue, Origin,
    Unresolved,
  },
};

struct ParsedObject {
  entries: BTreeMap<String, ParsedValue>,
  origin: Origin,
  replaced: bool,
}

enum ParsedValue {
  Scalar(ConfigValue),
  List(Vec<ParsedValue>, Origin),
  Object(ParsedObject),
}

impl ParsedValue {
  /// Kind of this value in a concatenation with `other`. Keys are scanned only next to a list, the
  /// one place where an indexed object differs from other objects.
  fn concat_kind(&self, other: &Self) -> ConcatKind {
    match self {
      | Self::Scalar(_) => ConcatKind::Simple,
      | Self::List(..) => ConcatKind::List,
      | Self::Object(object) if matches!(other, Self::List(..)) && object.has_index_key() => ConcatKind::IndexedObject,
      | Self::Object(_) => ConcatKind::Object,
    }
  }
}

impl ParsedObject {
  fn has_index_key(&self) -> bool {
    self.entries.keys().any(|key| IndexKey::parse(key.as_bytes()).is_some())
  }
}

/// Field value or array element that later values on the same line may still extend.
struct OpenValue {
  value: ParsedValue,
  span: Range<usize>,
}

enum Frame {
  Object {
    origin: Origin,
    entries: BTreeMap<String, ParsedValue>,
    pending: Option<(ConfigPath, usize)>,
    open: Option<OpenValue>,
    braced: bool,
  },
  Array {
    origin: Origin,
    items: Vec<ParsedValue>,
    open: Option<OpenValue>,
  },
}

enum State {
  ObjectKeyOrEnd,
  ObjectKey,
  ArrayValueOrEnd,
  ExpectValue,
  AfterValue,
}

struct MergeFrame {
  entries: BTreeMap<String, ParsedValue>,
  origin: Origin,
  replaced: bool,
  iter: MapIntoIter<String, ParsedValue>,
  pending_key: Option<String>,
}

enum MaterializeFrame {
  Object {
    origin: Origin,
    replaced: bool,
    out: BTreeMap<String, ConfigValue>,
    iter: MapIntoIter<String, ParsedValue>,
    pending_key: Option<String>,
  },
  List {
    origin: Origin,
    out: Vec<ConfigValue>,
    iter: VecIntoIter<ParsedValue>,
  },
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
  completed: Option<ParsedValue>,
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
    let root = self.completed.take().ok_or_else(|| self.err(eof.line, "missing root document value"))?;
    Ok(materialize_value(root))
  }

  fn open_object(&mut self, line: usize, braced: bool) -> Result<State, ConfigError> {
    self.tokenizer.step_depth(line, true)?;
    let origin = self.tokenizer.origin_at(line);
    self.stack.push(Frame::Object { origin, entries: BTreeMap::new(), pending: None, open: None, braced });
    Ok(State::ObjectKeyOrEnd)
  }

  fn open_array(&mut self, line: usize) -> Result<State, ConfigError> {
    self.tokenizer.step_depth(line, true)?;
    let origin = self.tokenizer.origin_at(line);
    self.stack.push(Frame::Array { origin, items: Vec::new(), open: None });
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
      | TokenKind::Null => ParsedValue::Scalar(ConfigValue::Null(origin)),
      | TokenKind::Bool(b) => ParsedValue::Scalar(ConfigValue::Bool(b, origin)),
      | TokenKind::Int(n) => ParsedValue::Scalar(ConfigValue::Int(n, origin)),
      | TokenKind::BigInt(n) => ParsedValue::Scalar(ConfigValue::BigInt(n, origin)),
      | TokenKind::Double(d) => ParsedValue::Scalar(ConfigValue::Double(d, origin)),
      | TokenKind::String(s) | TokenKind::Unquoted(s) => ParsedValue::Scalar(ConfigValue::String(s, origin)),
      | TokenKind::Substitution { path, optional } => {
        ParsedValue::Scalar(ConfigValue::Unresolved(Unresolved::Substitution { path, optional, origin }))
      },
      | _ => return Err(self.err(tok.line, "expected HOCON value")),
    };
    self.extend_open_value(val)?;
    Ok(State::AfterValue)
  }

  fn step_after(&mut self) -> Result<State, ConfigError> {
    if self.tokenizer.value_continues()? {
      return Ok(State::ExpectValue);
    }
    self.close_open_value()?;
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
      | Some(Frame::Object { origin, entries, .. }) => {
        ParsedValue::Object(ParsedObject { entries, origin, replaced: false })
      },
      | Some(Frame::Array { origin, items, .. }) => ParsedValue::List(items, origin),
      | None => return Err(self.err(line, "mismatched closing delimiter")),
    };
    if self.stack.is_empty() {
      self.completed = Some(value);
    } else {
      self.extend_open_value(value)?;
    }
    Ok(State::AfterValue)
  }

  fn open_value_mut(&mut self) -> Option<&mut Option<OpenValue>> {
    self.stack.last_mut().map(|frame| match frame {
      | Frame::Object { open, .. } | Frame::Array { open, .. } => open,
    })
  }

  fn extend_open_value(&mut self, value: ParsedValue) -> Result<(), ConfigError> {
    let span = self.tokenizer.token_span();
    let value = match self.open_value_mut().and_then(Option::take) {
      | Some(left) => self.concat(left, value, &span)?,
      | None => value,
    };
    if let Some(open) = self.open_value_mut() {
      *open = Some(OpenValue { value, span });
    }
    Ok(())
  }

  fn concat(&self, left: OpenValue, right: ParsedValue, span: &Range<usize>) -> Result<ParsedValue, ConfigError> {
    if is_unresolved_parsed(&left.value) || is_unresolved_parsed(&right) {
      let gap = self.tokenizer.source(left.span.end..span.start);
      let left_val = materialize_value(left.value);
      let right_val = materialize_value(right);
      let origin = left_val.origin().clone();
      let mut parts = match left_val {
        | ConfigValue::Unresolved(Unresolved::Concatenation(existing, _)) => existing,
        | other => vec![ConcatPart::new(String::new(), other)],
      };
      parts.push(ConcatPart::new(gap.to_string(), right_val));
      return Ok(ParsedValue::Scalar(ConfigValue::Unresolved(Unresolved::Concatenation(parts, origin))));
    }
    let (left_kind, right_kind) = (left.value.concat_kind(&right), right.concat_kind(&left.value));
    let decision = ConcatDecision::decide(left_kind, right_kind);
    let gap = if decision.keeps_whitespace() { self.tokenizer.source(left.span.end..span.start) } else { "" };
    match (decision, left.value, right) {
      | (ConcatDecision::JoinStrings, ParsedValue::Scalar(first), ParsedValue::Scalar(second)) => {
        let origin = first.origin().clone();
        let mut text = scalar_text(first, self.tokenizer.source(left.span));
        text.push_str(gap);
        text.push_str(&scalar_text(second, self.tokenizer.source(span.clone())));
        Ok(ParsedValue::Scalar(ConfigValue::String(text, origin)))
      },
      | (ConcatDecision::AppendLists, ParsedValue::List(mut items, origin), ParsedValue::List(more, _)) => {
        items.extend(more);
        Ok(ParsedValue::List(items, origin))
      },
      | (ConcatDecision::AppendLists, ParsedValue::List(mut items, origin), ParsedValue::Object(more)) => {
        items.extend(indexed_values(more.entries));
        Ok(ParsedValue::List(items, origin))
      },
      | (ConcatDecision::AppendLists, ParsedValue::Object(first), ParsedValue::List(more, _)) => {
        let mut items = indexed_values(first.entries);
        items.extend(more);
        Ok(ParsedValue::List(items, first.origin))
      },
      | (ConcatDecision::MergeObjects, ParsedValue::Object(first), ParsedValue::Object(second)) => {
        Ok(ParsedValue::Object(merge_objects_iter(first, second)))
      },
      | _ => Err(ConfigError::WrongType {
        path: self.current_path(),
        expected: concat_kind_name(left_kind),
        actual: concat_kind_name(right_kind),
      }),
    }
  }

  fn current_path(&self) -> String {
    let segments: Vec<String> = self
      .stack
      .iter()
      .filter_map(|frame| match frame {
        | Frame::Object { pending: Some((path, _)), .. } => Some(path.segments()),
        | _ => None,
      })
      .flatten()
      .cloned()
      .collect();
    render_path_segments(&segments)
  }

  fn close_open_value(&mut self) -> Result<(), ConfigError> {
    match self.open_value_mut().and_then(Option::take) {
      | Some(open) => self.attach(open.value),
      | None => Ok(()),
    }
  }

  fn attach(&mut self, value: ParsedValue) -> Result<(), ConfigError> {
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

fn scalar_text(value: ConfigValue, source: &str) -> String {
  match value {
    | ConfigValue::String(text, _) => text,
    | _ => source.to_string(),
  }
}

fn concat_kind_name(kind: ConcatKind) -> &'static str {
  match kind {
    | ConcatKind::Simple => "string",
    | ConcatKind::List => "list",
    | ConcatKind::Object | ConcatKind::IndexedObject => "object",
  }
}

fn insert_path_value(
  entries: &mut BTreeMap<String, ParsedValue>,
  path: &ConfigPath,
  value: ParsedValue,
  origin: &Origin,
) {
  let segs = path.segments();
  let mut cur = value;
  for seg in segs[1..].iter().rev() {
    let mut map = BTreeMap::new();
    map.insert(seg.clone(), cur);
    cur = ParsedValue::Object(ParsedObject { entries: map, origin: origin.clone(), replaced: false });
  }
  merge_entry(entries, segs[0].clone(), cur);
}

fn is_unresolved_parsed(value: &ParsedValue) -> bool {
  matches!(value, ParsedValue::Scalar(ConfigValue::Unresolved(_)))
}

fn contains_unresolved_parsed(value: &ParsedValue) -> bool {
  let mut stack = vec![value];
  while let Some(cur) = stack.pop() {
    match cur {
      | ParsedValue::Scalar(ConfigValue::Unresolved(_)) => return true,
      | ParsedValue::Scalar(_) => {},
      | ParsedValue::List(items, _) => stack.extend(items.iter()),
      | ParsedValue::Object(obj) => stack.extend(obj.entries.values()),
    }
  }
  false
}

fn try_merge_pair(
  entries: &mut BTreeMap<String, ParsedValue>,
  key: String,
  incoming: ParsedValue,
) -> Option<(String, ParsedObject, ParsedObject)> {
  if is_unresolved_parsed(&incoming)
    || (matches!(incoming, ParsedValue::List(..)) && contains_unresolved_parsed(&incoming))
  {
    let combined = match entries.remove(&key) {
      | Some(existing) => ParsedValue::Scalar(delay_merge(materialize_value(incoming), materialize_value(existing))),
      | None => incoming,
    };
    entries.insert(key, combined);
    return None;
  }
  let ParsedValue::Object(mut inc_obj) = incoming else {
    entries.insert(key, incoming);
    return None;
  };
  match entries.remove(&key) {
    | None => {
      entries.insert(key, ParsedValue::Object(inc_obj));
      None
    },
    | Some(ParsedValue::Object(ext_obj)) if !inc_obj.replaced => Some((key, ext_obj, inc_obj)),
    | Some(existing @ ParsedValue::Object(_)) => {
      let inc_val = ParsedValue::Object(inc_obj);
      let combined = if contains_unresolved_parsed(&inc_val) {
        ParsedValue::Scalar(delay_merge(materialize_value(inc_val), materialize_value(existing)))
      } else {
        inc_val
      };
      entries.insert(key, combined);
      None
    },
    | Some(existing @ ParsedValue::Scalar(ConfigValue::Unresolved(_))) if !inc_obj.replaced => {
      let combined = delay_merge(materialize_value(ParsedValue::Object(inc_obj)), materialize_value(existing));
      entries.insert(key, ParsedValue::Scalar(combined));
      None
    },
    | Some(existing) => {
      inc_obj.replaced = true;
      let inc_val = ParsedValue::Object(inc_obj);
      let combined = if contains_unresolved_parsed(&inc_val) {
        ParsedValue::Scalar(delay_merge(materialize_value(inc_val), materialize_value(existing)))
      } else {
        inc_val
      };
      entries.insert(key, combined);
      None
    },
  }
}

fn merge_entry(entries: &mut BTreeMap<String, ParsedValue>, key: String, incoming: ParsedValue) {
  if let Some((k, existing, incoming_obj)) = try_merge_pair(entries, key, incoming) {
    entries.insert(k, ParsedValue::Object(merge_objects_iter(existing, incoming_obj)));
  }
}

fn merge_objects_iter(existing: ParsedObject, incoming: ParsedObject) -> ParsedObject {
  let mut stack = vec![MergeFrame {
    entries: existing.entries,
    origin: existing.origin,
    replaced: existing.replaced,
    iter: incoming.entries.into_iter(),
    pending_key: None,
  }];
  loop {
    let Some(frame) = stack.last_mut() else {
      return ParsedObject { entries: BTreeMap::new(), origin: Origin::new("merge", 0), replaced: false };
    };
    let Some((k, incoming_val)) = frame.iter.next() else {
      let Some(done) = stack.pop() else {
        continue;
      };
      let merged = ParsedObject { entries: done.entries, origin: done.origin, replaced: done.replaced };
      let Some(parent) = stack.last_mut() else {
        return merged;
      };
      if let Some(pk) = parent.pending_key.take() {
        parent.entries.insert(pk, ParsedValue::Object(merged));
      }
      continue;
    };
    if let Some((pk, ext_obj, inc_obj)) = try_merge_pair(&mut frame.entries, k, incoming_val) {
      frame.pending_key = Some(pk);
      stack.push(MergeFrame {
        entries: ext_obj.entries,
        origin: ext_obj.origin,
        replaced: ext_obj.replaced,
        iter: inc_obj.entries.into_iter(),
        pending_key: None,
      });
    }
  }
}

fn materialize_value(root: ParsedValue) -> ConfigValue {
  let mut stack = Vec::new();
  let mut current = match push_materialize(&mut stack, root) {
    | Some(val) => return val,
    | None => None,
  };
  while let Some(frame) = stack.last_mut() {
    if let Some(done_val) = current.take() {
      attach_materialized(frame, done_val);
    }
    if let Some(child) = next_materialize_child(frame) {
      current = push_materialize(&mut stack, child);
      continue;
    }
    let Some(done) = stack.pop() else {
      continue;
    };
    let finished = finish_materialize_frame(done);
    if stack.is_empty() {
      return finished;
    }
    current = Some(finished);
  }
  ConfigValue::Null(Origin::new("materialize", 0))
}

fn attach_materialized(frame: &mut MaterializeFrame, value: ConfigValue) {
  match frame {
    | MaterializeFrame::Object { out, pending_key, .. } => {
      if let Some(k) = pending_key.take() {
        out.insert(k, value);
      }
    },
    | MaterializeFrame::List { out, .. } => out.push(value),
  }
}

fn next_materialize_child(frame: &mut MaterializeFrame) -> Option<ParsedValue> {
  match frame {
    | MaterializeFrame::Object { iter, pending_key, .. } => iter.next().map(|(k, v)| {
      *pending_key = Some(k);
      v
    }),
    | MaterializeFrame::List { iter, .. } => iter.next(),
  }
}

fn finish_materialize_frame(frame: MaterializeFrame) -> ConfigValue {
  match frame {
    | MaterializeFrame::Object { origin, replaced, out, .. } => {
      ConfigValue::Object(ConfigObject::from_parts(out, origin, replaced))
    },
    | MaterializeFrame::List { origin, out, .. } => ConfigValue::List(out, origin),
  }
}

fn push_materialize(stack: &mut Vec<MaterializeFrame>, value: ParsedValue) -> Option<ConfigValue> {
  match value {
    | ParsedValue::Scalar(v) => Some(v),
    | ParsedValue::Object(obj) => {
      stack.push(MaterializeFrame::Object {
        origin: obj.origin,
        replaced: obj.replaced,
        out: BTreeMap::new(),
        iter: obj.entries.into_iter(),
        pending_key: None,
      });
      None
    },
    | ParsedValue::List(items, origin) => {
      stack.push(MaterializeFrame::List { origin, out: Vec::with_capacity(items.len()), iter: items.into_iter() });
      None
    },
  }
}
