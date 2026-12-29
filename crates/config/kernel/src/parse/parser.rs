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
  merge::FallbackRule,
  text::NestingBudget,
};
use fraktor_config_port::ConfigSource;

use crate::{
  config_error::ConfigError,
  include::IncludeContext,
  parse::{
    include::{IncludeHandling, IncludeStatement},
    tokenizer::{Token, TokenKind, Tokenizer},
  },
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
  /// Whether a substitution has to be resolved before the object has its value.
  fn has_unresolved(&self) -> bool {
    let mut left: Vec<&ParsedValue> = self.entries.values().collect();
    while let Some(value) = left.pop() {
      match value {
        | ParsedValue::Scalar(ConfigValue::Unresolved(_)) => return true,
        | ParsedValue::Scalar(_) => {},
        | ParsedValue::List(items, _) => left.extend(items),
        | ParsedValue::Object(object) => left.extend(object.entries.values()),
      }
    }
    false
  }

  fn has_index_key(&self) -> bool {
    self.entries.keys().any(|key| IndexKey::parse(key.as_bytes()).is_some())
  }
}

/// Field whose value comes next.
struct PendingField {
  path: ConfigPath,
  line: usize,
  /// Whether `+=` stands before the value.
  appends: bool,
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
    pending: Option<PendingField>,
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
  origin: &Origin,
  budget: NestingBudget,
  includes: IncludeHandling<'_, '_>,
) -> Result<ConfigObject, ConfigError> {
  root_object(parse_hocon_value(input, origin, budget, includes)?)
}

/// Parses `source` and the documents that it includes.
pub(crate) fn parse_source(
  source: &ConfigSource,
  budget: NestingBudget,
  includes: &mut IncludeContext<'_>,
) -> Result<ConfigObject, ConfigError> {
  let tokenizer = Tokenizer::new(source.text(), Origin::new(source.origin(), 1), budget).with_syntax(source.syntax());
  let (root, _) = parse_document(tokenizer, IncludeHandling::Follow(includes), Vec::new())?;
  root_object(materialize_value(root))
}

fn root_object(root: ConfigValue) -> Result<ConfigObject, ConfigError> {
  match root {
    | ConfigValue::Object(object) => Ok(object),
    | other => Err(not_an_object(other.origin())),
  }
}

fn not_an_object(origin: &Origin) -> ConfigError {
  ConfigError::Parse { origin: origin.clone(), reason: "root configuration value must be an object".to_string() }
}

pub(crate) fn parse_hocon_value(
  input: &str,
  origin: &Origin,
  budget: NestingBudget,
  includes: IncludeHandling<'_, '_>,
) -> Result<ConfigValue, ConfigError> {
  let tokenizer = Tokenizer::new(input, origin.with_line(1), budget);
  parse_document(tokenizer, includes, Vec::new()).map(|(root, _)| materialize_value(root))
}

/// Returns the root of the document, which is included in the object at `place`, and what is left of the budget.
fn parse_document(
  tokenizer: Tokenizer<'_>,
  includes: IncludeHandling<'_, '_>,
  place: Vec<String>,
) -> Result<(ParsedValue, NestingBudget), ConfigError> {
  let mut parser = HoconParser { tokenizer, stack: Vec::new(), completed: None, includes, place };
  let root = parser.parse_root()?;
  Ok((root, parser.tokenizer.budget()))
}

struct HoconParser<'a, 'c, 'r> {
  tokenizer: Tokenizer<'a>,
  stack: Vec<Frame>,
  completed: Option<ParsedValue>,
  includes: IncludeHandling<'c, 'r>,
  /// The path of the object that has the `include` statement for this document.
  place: Vec<String>,
}

impl HoconParser<'_, '_, '_> {
  fn parse_root(&mut self) -> Result<ParsedValue, ConfigError> {
    let mut state = match self.tokenizer.peek_byte_after_ws()? {
      | Some((b'{', _)) => {
        let line = self.tokenizer.consume_punct(b'{')?;
        self.open_object(line, true)?
      },
      | Some((b'[', _)) => {
        let line = self.tokenizer.consume_punct(b'[')?;
        self.open_array(line)?
      },
      | _ if self.tokenizer.is_json() => {
        return Err(self.err(self.tokenizer.line(), "a JSON document must be an object or an array"));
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
    if self.tokenizer.at_include() {
      self.step_include()?;
      return self.step_separator();
    }
    let (path, key_line) = self.tokenizer.scan_key_path()?;
    let appends = self.consume_key_value_separator(key_line)?;
    if appends && self.is_inside_list() {
      return Err(self.err(key_line, "'+=' has no place inside a list, whose elements no substitution can name"));
    }
    let field = PendingField { path, line: key_line, appends };
    self.step_field_depth(&field, true)?;
    if let Some(Frame::Object { pending, .. }) = self.stack.last_mut() {
      *pending = Some(field);
    }
    Ok(State::ExpectValue)
  }

  /// Puts the fields of the documents that the statement stands for in its place (`HOCON.md:995-1006`).
  fn step_include(&mut self) -> Result<(), ConfigError> {
    let statement = IncludeStatement::read(&mut self.tokenizer)?;
    let origin = self.tokenizer.origin_at(statement.line);
    let is_inside_list = self.is_inside_list();
    let place = self.segments_from_root(self.current_segments());
    let context = match &mut self.includes {
      | IncludeHandling::Ignore => return Ok(()),
      | IncludeHandling::Refuse => {
        return Err(self.err(statement.line, "an include statement cannot be followed without an includer"));
      },
      | IncludeHandling::Follow(context) => context,
    };
    let Some(Frame::Object { entries, .. }) = self.stack.last_mut() else {
      return Ok(());
    };
    for source in context.find(&statement, &origin)? {
      context.open(&source, &origin)?;
      let tokenizer = Tokenizer::new(source.text(), Origin::new(source.origin(), 1), self.tokenizer.budget())
        .with_syntax(source.syntax());
      let (root, budget) = parse_document(tokenizer, IncludeHandling::Follow(context), place.clone())?;
      context.close();
      self.tokenizer.set_budget(budget);
      let included = match root {
        | ParsedValue::Object(object) => object,
        | other => return Err(not_an_object(materialize_value(other).origin())),
      };
      if is_inside_list && included.has_unresolved() {
        let reason = "a document that is included inside a list cannot have substitutions";
        return Err(ConfigError::Include { origin, reason: reason.to_string() });
      }
      for (key, value) in included.entries {
        merge_entry(entries, key, value);
      }
    }
    Ok(())
  }

  /// Returns `true` for the separator `+=`.
  fn consume_key_value_separator(&mut self, key_line: usize) -> Result<bool, ConfigError> {
    let Some((b, line)) = self.tokenizer.peek_byte_after_ws()? else {
      return Err(self.err(key_line, "expected ':', '=', '+=', or '{' after object key"));
    };
    if self.tokenizer.is_json() && b != b':' {
      return Err(self.err(line, "expected ':' after a key in a JSON document"));
    }
    if self.tokenizer.take("+=")? {
      return Ok(true);
    }
    match FieldSeparator::classify_key_value_separator(b) {
      | FieldSeparator::KeyValue => {
        self.tokenizer.consume_punct(b)?;
        Ok(false)
      },
      | FieldSeparator::ImpliedBrace => Ok(false),
      | _ => Err(self.err(line, "expected ':', '=', '+=', or '{' after object key")),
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
      | TokenKind::Number(number) => ParsedValue::Scalar(number),
      | TokenKind::String(s) | TokenKind::Unquoted(s) => ParsedValue::Scalar(ConfigValue::String(s, origin)),
      | TokenKind::Substitution { path, optional, list_suffix } => {
        let path = self.path_from_root(path.segments().to_vec(), tok.line)?;
        let include_keys = self.place.len();
        ParsedValue::Scalar(ConfigValue::Unresolved(Unresolved::Substitution {
          path,
          include_keys,
          optional,
          list_suffix,
          origin,
        }))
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
    self.step_separator()
  }

  /// Goes on after a field, an `include` statement, or an array element.
  fn step_separator(&mut self) -> Result<State, ConfigError> {
    let (saw_comma, mut saw_newline, next) = self.tokenizer.consume_item_separator()?;
    if self.tokenizer.is_json() {
      saw_newline = false;
      if let (true, Some((b'}' | b']', line))) = (saw_comma, next) {
        return Err(self.err(line, "a JSON document has no comma after the last item"));
      }
    }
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
      let left_val = materialize_value(left.value);
      let right_val = materialize_value(right);
      let origin = left_val.origin().clone();
      let mut parts = match left_val {
        | ConfigValue::Unresolved(Unresolved::Concatenation(existing, _)) => existing,
        | other => vec![ConcatPart::new(String::new(), other)],
      };
      let is_container = |value: &ConfigValue| matches!(value, ConfigValue::List(..) | ConfigValue::Object(_));
      // Whitespace next to a list or an object has no meaning, and the span of such a value covers its last token only.
      let beside_container = parts.last().is_some_and(|part| is_container(part.value())) || is_container(&right_val);
      let gap = if beside_container { "" } else { self.tokenizer.source(left.span.end..span.start) };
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

  fn pending_fields(&self) -> impl Iterator<Item = &PendingField> {
    self.stack.iter().filter_map(|frame| match frame {
      | Frame::Object { pending, .. } => pending.as_ref(),
      | Frame::Array { .. } => None,
    })
  }

  fn current_segments(&self) -> Vec<String> {
    self.pending_fields().flat_map(|field| field.path.segments()).cloned().collect()
  }

  /// The keys from the configuration root to what stands at `segments` in this document.
  fn segments_from_root(&self, segments: Vec<String>) -> Vec<String> {
    self.place.iter().cloned().chain(segments).collect()
  }

  fn path_from_root(&self, segments: Vec<String>, line: usize) -> Result<ConfigPath, ConfigError> {
    ConfigPath::from_segments(self.segments_from_root(segments))
      .map_err(|_| self.err(line, "path depth exceeds maximum"))
  }

  fn current_path(&self) -> String {
    render_path_segments(&self.current_segments())
  }

  /// Whether the innermost object is in an array or in the value of a `+=`, which becomes an element.
  fn is_inside_list(&self) -> bool {
    self.stack.iter().any(|frame| matches!(frame, Frame::Array { .. }))
      || self.pending_fields().any(|field| field.appends)
  }

  fn close_open_value(&mut self) -> Result<(), ConfigError> {
    match self.open_value_mut().and_then(Option::take) {
      | Some(open) => self.attach(open.value),
      | None => Ok(()),
    }
  }

  fn attach(&mut self, mut value: ParsedValue) -> Result<(), ConfigError> {
    let segments = self.current_segments();
    let pending_field = match self.stack.last_mut() {
      | Some(Frame::Object { pending, .. }) => pending.take(),
      | Some(Frame::Array { items, .. }) => {
        items.push(value);
        return Ok(());
      },
      | None => return Ok(()),
    };
    if let Some(field) = pending_field {
      self.step_field_depth(&field, false)?;
      let origin = self.tokenizer.origin_at(field.line);
      if field.appends {
        let path = self.path_from_root(segments, field.line)?;
        value = appended(path, self.place.len(), value, origin.clone());
      }
      let is_json = self.tokenizer.is_json();
      if let Some(Frame::Object { entries, .. }) = self.stack.last_mut() {
        if is_json && entries.contains_key(&field.path.segments()[0]) {
          return Err(self.err(field.line, "a JSON document has the same key twice in an object"));
        }
        insert_path_value(entries, &field.path, value, &origin);
      }
    }
    Ok(())
  }

  /// Counts the objects that the path stands for, and the list around an appended value.
  fn step_field_depth(&mut self, field: &PendingField, enter: bool) -> Result<(), ConfigError> {
    for _ in 1..field.path.len() + usize::from(field.appends) {
      self.tokenizer.step_depth(field.line, enter)?;
    }
    Ok(())
  }

  fn err(&self, line: usize, reason: &str) -> ConfigError {
    ConfigError::Parse { origin: self.tokenizer.origin_at(line), reason: reason.to_string() }
  }
}

/// The value of `path += value`, which is `${?path} [value]` (`HOCON.md:719-736`).
fn appended(path: ConfigPath, include_keys: usize, value: ParsedValue, origin: Origin) -> ParsedValue {
  let previous =
    Unresolved::Substitution { path, include_keys, optional: true, list_suffix: false, origin: origin.clone() };
  let list = materialize_value(ParsedValue::List(vec![value], origin.clone()));
  let parts = [ConfigValue::Unresolved(previous), list].map(|part| ConcatPart::new(String::new(), part));
  ParsedValue::Scalar(ConfigValue::Unresolved(Unresolved::Concatenation(parts.into(), origin)))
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

fn try_merge_pair(
  entries: &mut BTreeMap<String, ParsedValue>,
  key: String,
  incoming: ParsedValue,
) -> Option<(String, ParsedObject, ParsedObject)> {
  if is_unresolved_parsed(&incoming) {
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
    | Some(ParsedValue::Object(_)) => {
      entries.insert(key, ParsedValue::Object(inc_obj));
      None
    },
    | Some(existing @ ParsedValue::Scalar(ConfigValue::Unresolved(_))) if !inc_obj.replaced => {
      let combined = delay_merge(materialize_value(ParsedValue::Object(inc_obj)), materialize_value(existing));
      entries.insert(key, ParsedValue::Scalar(combined));
      None
    },
    | Some(_) => {
      inc_obj.replaced = true;
      entries.insert(key, ParsedValue::Object(inc_obj));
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
      ConfigValue::Object(ConfigObject::from_parts(out, origin, FallbackRule::of_definition(replaced)))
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
