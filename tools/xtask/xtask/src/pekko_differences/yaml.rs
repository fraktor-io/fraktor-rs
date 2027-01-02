// SPDX-License-Identifier: Apache-2.0
//! Reads YAML with the scalar rules of YAML 1.1, as PyYAML does for the other checks of the ledger.
//! `serde-saphyr` hides whether a scalar had quotes, so a date or `y` would get another type here.

use std::collections::BTreeMap;

use granit_parser::{Event, Parser, StrInput, Tag};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Scalar {
  Null,
  Bool(bool),
  Int,
  Float,
  Date,
  DateTime,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Node {
  Text(String),
  /// Another scalar, and how the file writes it.
  Scalar(Scalar, String),
  List(Vec<Node>),
  Map(Vec<(Node, Node)>),
}

impl Node {
  pub(super) fn as_text(&self) -> Option<&str> {
    match self {
      | Node::Text(text) => Some(text),
      | _ => None,
    }
  }

  pub(super) fn as_map(&self) -> Option<&[(Node, Node)]> {
    match self {
      | Node::Map(entries) => Some(entries),
      | _ => None,
    }
  }

  /// The value of the key. The last one counts where a key may repeat.
  pub(super) fn get(&self, key: &str) -> Option<&Node> {
    self.as_map()?.iter().rev().find(|(name, _)| name.as_text() == Some(key)).map(|(_, value)| value)
  }

  /// Every text in the values, at any depth.
  pub(super) fn texts(&self) -> Vec<&str> {
    match self {
      | Node::Text(text) => vec![text],
      | Node::Scalar(..) => Vec::new(),
      | Node::List(items) => items.iter().flat_map(Node::texts).collect(),
      | Node::Map(entries) => entries.iter().flat_map(|(_, value)| value.texts()).collect(),
    }
  }

  /// The name that the messages give to the type of the value.
  pub(super) fn type_name(&self) -> &'static str {
    match self {
      | Node::Text(_) => "str",
      | Node::Scalar(Scalar::Null, _) => "NoneType",
      | Node::Scalar(Scalar::Bool(_), _) => "bool",
      | Node::Scalar(Scalar::Int, _) => "int",
      | Node::Scalar(Scalar::Float, _) => "float",
      | Node::Scalar(Scalar::Date, _) => "date",
      | Node::Scalar(Scalar::DateTime, _) => "datetime",
      | Node::List(_) => "list",
      | Node::Map(_) => "dict",
    }
  }

  /// A scalar as a message shows it.
  pub(super) fn shown(&self) -> String {
    match self {
      | Node::Scalar(Scalar::Null, _) => "None".to_owned(),
      | Node::Scalar(Scalar::Bool(true), _) => "True".to_owned(),
      | Node::Scalar(Scalar::Bool(false), _) => "False".to_owned(),
      | Node::Text(text) | Node::Scalar(_, text) => text.clone(),
      | Node::List(_) | Node::Map(_) => String::new(),
    }
  }
}

/// What the keys of a mapping may be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Keys {
  /// Each key is a text and stands there once.
  UniqueTexts,
  /// Any scalar. The last one of several equal keys counts.
  Any,
}

/// Where Python splits a text into lines.
pub(super) fn is_line_break(character: char) -> bool {
  matches!(character, '\n' | '\r' | '\u{b}' | '\u{c}' | '\u{1c}'..='\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

fn is_printable(character: char) -> bool {
  matches!(character, '\t' | '\n' | '\r' | ' '..='~' | '\u{85}' | '\u{a0}'..='\u{fffd}' | '\u{10000}'..)
}

/// Splits off the longest start of the text whose bytes pass.
fn take(text: &str, passes: impl Fn(u8) -> bool) -> (&str, &str) {
  text.split_at(text.bytes().position(|byte| !passes(byte)).unwrap_or(text.len()))
}

fn only(text: &str, passes: impl Fn(u8) -> bool) -> bool {
  !text.is_empty() && text.bytes().all(passes)
}

fn is_digits(text: &str, length: std::ops::RangeInclusive<usize>) -> bool {
  length.contains(&text.len()) && only(text, |byte| byte.is_ascii_digit())
}

/// `:59` once or more, as in the sexagesimal numbers of YAML 1.1.
fn is_sixties(text: &str) -> bool {
  text.strip_prefix(':').is_some_and(|parts| {
    parts.split(':').all(|part| is_digits(part, 1..=1) || (is_digits(part, 2..=2) && part.as_bytes()[0] < b'6'))
  })
}

fn is_int(text: &str) -> bool {
  let text = text.strip_prefix(['-', '+']).unwrap_or(text);
  if let Some(digits) = text.strip_prefix("0b") {
    return only(digits, |byte| matches!(byte, b'0' | b'1' | b'_'));
  }
  if let Some(digits) = text.strip_prefix("0x") {
    return only(digits, |byte| byte.is_ascii_hexdigit() || byte == b'_');
  }
  if let Some(digits) = text.strip_prefix('0') {
    return digits.is_empty() || only(digits, |byte| matches!(byte, b'0'..=b'7' | b'_'));
  }
  let (digits, rest) = take(text, |byte| byte.is_ascii_digit() || byte == b'_');
  digits.starts_with(|c: char| c.is_ascii_digit()) && (rest.is_empty() || is_sixties(rest))
}

fn is_float(text: &str) -> bool {
  let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
  if matches!(unsigned, ".inf" | ".Inf" | ".INF") || matches!(text, ".nan" | ".NaN" | ".NAN") {
    return true;
  }
  let Some((whole, fraction)) = unsigned.split_once('.') else { return false };
  let (fraction, exponent) = take(fraction, |byte| byte.is_ascii_digit() || byte == b'_');
  let has_exponent = exponent
    .strip_prefix(['e', 'E'])
    .and_then(|exponent| exponent.strip_prefix(['-', '+']))
    .is_some_and(|digits| only(digits, |byte| byte.is_ascii_digit()));
  let starts_with_digit = |text: &str| text.starts_with(|c: char| c.is_ascii_digit());
  let (digits, sixties) = take(whole, |byte| byte.is_ascii_digit() || byte == b'_');
  if whole.is_empty() {
    return unsigned == text && starts_with_digit(fraction) && (exponent.is_empty() || has_exponent);
  }
  starts_with_digit(digits)
    && if sixties.is_empty() { exponent.is_empty() || has_exponent } else { is_sixties(sixties) && exponent.is_empty() }
}

fn is_time(text: &str) -> bool {
  let (clock, rest) = take(text, |byte| byte.is_ascii_digit() || byte == b':');
  let clock: Vec<&str> = clock.split(':').collect();
  let [hour, minute, second] = clock[..] else { return false };
  let rest = rest.strip_prefix('.').map_or(rest, |rest| take(rest, |byte| byte.is_ascii_digit()).1);
  let zone = rest.trim_start_matches([' ', '\t']);
  let is_offset = |offset: &str| match offset.split_once(':') {
    | Some((hours, minutes)) => is_digits(hours, 1..=2) && is_digits(minutes, 2..=2),
    | None => is_digits(offset, 1..=2),
  };
  is_digits(hour, 1..=2)
    && is_digits(minute, 2..=2)
    && is_digits(second, 2..=2)
    && (rest.is_empty() || zone == "Z" || zone.strip_prefix(['-', '+']).is_some_and(is_offset))
}

fn timestamp(text: &str) -> Option<Scalar> {
  let (date, time) = take(text, |byte| byte.is_ascii_digit() || byte == b'-');
  let parts: Vec<&str> = date.split('-').collect();
  let [year, month, day] = parts[..] else { return None };
  if !is_digits(year, 4..=4) {
    return None;
  }
  if time.is_empty() {
    return (is_digits(month, 2..=2) && is_digits(day, 2..=2)).then_some(Scalar::Date);
  }
  let spaceless = time.trim_start_matches([' ', '\t']);
  let time = if spaceless.len() < time.len() { Some(spaceless) } else { time.strip_prefix(['T', 't']) };
  (is_digits(month, 1..=2) && is_digits(day, 1..=2) && time.is_some_and(is_time)).then_some(Scalar::DateTime)
}

/// What a scalar without quotes and tag is. `None` is a text.
fn plain_scalar(text: &str) -> Option<Scalar> {
  match text {
    | "" | "~" | "null" | "Null" | "NULL" => Some(Scalar::Null),
    | "yes" | "Yes" | "YES" | "true" | "True" | "TRUE" | "on" | "On" | "ON" => Some(Scalar::Bool(true)),
    | "no" | "No" | "NO" | "false" | "False" | "FALSE" | "off" | "Off" | "OFF" => Some(Scalar::Bool(false)),
    | _ if is_int(text) => Some(Scalar::Int),
    | _ if is_float(text) => Some(Scalar::Float),
    | _ => timestamp(text),
  }
}

fn tagged_scalar(tag: &Tag, text: &str) -> Result<Option<Scalar>, String> {
  match tag.core_suffix() {
    | Some("str") => Ok(None),
    | Some("null") => Ok(Some(Scalar::Null)),
    | Some("bool") => match plain_scalar(&text.to_lowercase()) {
      | Some(value @ Scalar::Bool(_)) => Ok(Some(value)),
      | _ => Err(format!("{text} is no boolean")),
    },
    | Some("int") => Ok(Some(Scalar::Int)),
    | Some("float") => Ok(Some(Scalar::Float)),
    | _ => Err(format!("unsupported tag {}", tag.original())),
  }
}

fn check_collection_tag(tag: Option<&Tag>, own: &str) -> Result<(), String> {
  match tag {
    | Some(tag) if tag.core_suffix() != Some(own) && tag.original() != "!" => {
      Err(format!("unsupported tag {}", tag.original()))
    },
    | _ => Ok(()),
  }
}

struct Reader<'a> {
  text:    &'a str,
  events:  Parser<'a, StrInput<'a>>,
  line:    usize,
  keys:    Keys,
  anchors: BTreeMap<usize, Node>,
}

impl<'a> Reader<'a> {
  fn next(&mut self) -> Result<Event<'a>, String> {
    let (event, span) = self.events.next().ok_or("unexpected end")?.map_err(|err| err.to_string())?;
    self.line = span.start.line();
    let after_tab = span.byte_range().is_some_and(|range| self.text[..range.start].ends_with('\t'));
    if after_tab && matches!(event, Event::Scalar { .. }) {
      return Err(format!("a tab before a scalar at line {}", self.line));
    }
    Ok(event)
  }

  fn anchored(&mut self, anchor: usize, node: Node) -> Node {
    if anchor != 0 {
      self.anchors.insert(anchor, node.clone());
    }
    node
  }

  fn node(&mut self, event: Event<'a>) -> Result<Node, String> {
    match event {
      | Event::Scalar { value, style, anchor_id, tag, .. } => {
        let scalar = match tag.filter(|tag| tag.original() != "!") {
          | Some(tag) => tagged_scalar(&tag, &value)?,
          | None if !style.is_plain() => None,
          | None if value.contains(['\t', '\u{85}', '\u{2028}', '\u{2029}']) => {
            return Err(format!("a tab or a line separator in a scalar without quotes at line {}", self.line))
          },
          | None if matches!(&*value, "<<" | "=") => {
            return Err(format!("unsupported `{value}` at line {}", self.line))
          },
          | None => plain_scalar(&value),
        };
        let text = value.into_owned();
        Ok(self.anchored(anchor_id, scalar.map_or(Node::Text(text.clone()), |scalar| Node::Scalar(scalar, text))))
      },
      | Event::SequenceStart { anchor_id, tag, .. } => {
        check_collection_tag(tag.as_deref(), "seq")?;
        let mut items = Vec::new();
        loop {
          match self.next()? {
            | Event::SequenceEnd { .. } => break,
            | event => items.push(self.node(event)?),
          }
        }
        Ok(self.anchored(anchor_id, Node::List(items)))
      },
      | Event::MappingStart { anchor_id, tag, .. } => {
        check_collection_tag(tag.as_deref(), "map")?;
        let entries = self.entries()?;
        Ok(self.anchored(anchor_id, Node::Map(entries)))
      },
      | Event::Alias { anchor_id, .. } => {
        self.anchors.get(&anchor_id).cloned().ok_or_else(|| format!("an alias inside its anchor at line {}", self.line))
      },
      | event => Err(format!("unexpected {event:?} at line {}", self.line)),
    }
  }

  fn entries(&mut self) -> Result<Vec<(Node, Node)>, String> {
    let mut entries: Vec<(Node, Node)> = Vec::new();
    loop {
      let key = match self.next()? {
        | Event::MappingEnd { .. } => return Ok(entries),
        | event => self.node(event)?,
      };
      let line = self.line;
      if matches!(key, Node::List(_) | Node::Map(_)) {
        return Err(format!("found unhashable key at line {line}"));
      }
      if self.keys == Keys::UniqueTexts {
        if key.as_text().is_none() {
          return Err(format!("found non-string key {} at line {line}", key.shown()));
        }
        if entries.iter().any(|(other, _)| *other == key) {
          return Err(format!("found duplicate key '{}' at line {line}", key.shown()));
        }
      }
      let value = self.next()?;
      let value = self.node(value)?;
      entries.push((key, value));
    }
  }
}

/// Reads the one document of the text. A text without a document is null.
pub(super) fn parse(text: &str, keys: Keys) -> Result<Node, String> {
  if let Some(character) = text.chars().find(|character| !is_printable(*character)) {
    return Err(format!("unacceptable character #x{:04x}", u32::from(character)));
  }
  let options = granit_parser::options! { block_scalar_eof_without_line_feed: true };
  let events = Parser::new_from_str_with_options(text, options);
  let mut reader = Reader { text, events, line: 0, keys, anchors: BTreeMap::new() };
  let mut document = None;
  loop {
    match reader.next()? {
      | Event::StreamStart { .. } | Event::DocumentStart { .. } | Event::DocumentEnd { .. } => {},
      | Event::StreamEnd { .. } => return Ok(document.unwrap_or(Node::Scalar(Scalar::Null, String::new()))),
      | _ if document.is_some() => return Err("expected a single document in the stream".to_owned()),
      | event => document = Some(reader.node(event)?),
    }
  }
}
