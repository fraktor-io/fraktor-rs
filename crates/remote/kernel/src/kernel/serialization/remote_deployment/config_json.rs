// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The JSON that `ConfigRenderOptions.concise` renders, the form of every `Config` on the wire
//! (`WireConfig.scala:41-42`).

use alloc::{collections::BTreeMap, format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::actor::deploy::DeploymentValue;

/// One value of a configuration.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum ConfigJson {
  /// `null`, which unsets a key.
  Null,
  /// A number, `true`, or `false`, as written.
  Literal(String),
  Text(String),
  List(Vec<ConfigJson>),
  Object(BTreeMap<String, ConfigJson>),
}

impl ConfigJson {
  /// Nothing nested deeper than this is read or written: a peer cannot make the reader recurse further, and
  /// what this side writes it can read.
  const MAX_DEPTH: usize = 32;

  /// Reads one value, or says why `text` is none.
  pub(super) fn parse(text: &str) -> Result<Self, String> {
    let mut reader = Reader { rest: text };
    let value = reader.value(0)?;
    reader.skip_whitespace();
    if reader.rest.is_empty() {
      Ok(value)
    } else {
      Err(reader.unexpected())
    }
  }

  /// Reads the JSON string at the start of `text`, and gives what follows it as well.
  pub(super) fn parse_leading_text(text: &str) -> Result<(String, &str), String> {
    let mut reader = Reader { rest: text };
    reader.expect('"')?;
    Ok((reader.text()?, reader.rest))
  }

  /// Whether `text` stands for a number without quotes, which no name of `f64` such as `-inf` does.
  fn is_number(text: &str) -> bool {
    text.starts_with(|first: char| first == '-' || first.is_ascii_digit())
      && text.chars().all(|character| character.is_ascii_digit() || matches!(character, '.' | 'e' | 'E' | '+' | '-'))
      && text.parse::<f64>().is_ok()
  }

  fn check_depth(depth: usize) -> Result<(), String> {
    if depth > Self::MAX_DEPTH {
      return Err(format!("nested deeper than [{}]", Self::MAX_DEPTH));
    }
    Ok(())
  }

  /// The value of a setting with its type, or why it has no JSON. `depth` counts the objects and lists
  /// around it.
  pub(super) fn from_value(value: &DeploymentValue, depth: usize) -> Result<Self, String> {
    Self::check_depth(depth)?;
    let nested = |value| Self::from_value(value, depth + 1);
    Ok(match value {
      | DeploymentValue::Null => Self::Null,
      | DeploymentValue::Boolean(flag) => Self::Literal(format!("{flag}")),
      | DeploymentValue::Number(number) if Self::is_number(number) => Self::Literal(number.clone()),
      | DeploymentValue::Number(other) => return Err(format!("[{other}] is no number")),
      | DeploymentValue::Text(text) => Self::Text(text.clone()),
      | DeploymentValue::List(items) => Self::List(items.iter().map(nested).collect::<Result<_, _>>()?),
      | DeploymentValue::Object(fields) => Self::Object(Self::from_fields(fields, depth)?),
    })
  }

  /// The values of a root object, as [`from_value`](Self::from_value) gives them.
  pub(super) fn from_root(fields: &BTreeMap<String, DeploymentValue>) -> Result<BTreeMap<String, Self>, String> {
    Self::from_fields(fields, 0)
  }

  fn from_fields(fields: &BTreeMap<String, DeploymentValue>, depth: usize) -> Result<BTreeMap<String, Self>, String> {
    fields.iter().map(|(key, value)| Ok((key.clone(), Self::from_value(value, depth + 1)?))).collect()
  }

  pub(super) fn into_values(fields: BTreeMap<String, Self>) -> BTreeMap<String, DeploymentValue> {
    fields.into_iter().map(|(key, value)| (key, value.into_value())).collect()
  }

  pub(super) fn into_value(self) -> DeploymentValue {
    match self {
      | Self::Null => DeploymentValue::Null,
      | Self::Literal(word) => match word.as_str() {
        | "true" => DeploymentValue::Boolean(true),
        | "false" => DeploymentValue::Boolean(false),
        | _ => DeploymentValue::Number(word),
      },
      | Self::Text(text) => DeploymentValue::Text(text),
      | Self::List(items) => DeploymentValue::List(items.into_iter().map(Self::into_value).collect()),
      | Self::Object(fields) => DeploymentValue::Object(Self::into_values(fields)),
    }
  }

  /// The text of a leaf that is no list.
  pub(super) fn scalar(&self) -> Option<&str> {
    match self {
      | Self::Literal(text) | Self::Text(text) => Some(text),
      | _ => None,
    }
  }

  pub(super) fn render(&self) -> String {
    let mut out = String::new();
    self.render_into(&mut out);
    out
  }

  fn render_into(&self, out: &mut String) {
    match self {
      | Self::Null => out.push_str("null"),
      | Self::Literal(text) => out.push_str(text),
      | Self::Text(text) => Self::render_text(text, out),
      | Self::List(items) => {
        out.push('[');
        for (index, value) in items.iter().enumerate() {
          if index > 0 {
            out.push(',');
          }
          value.render_into(out);
        }
        out.push(']');
      },
      | Self::Object(fields) => {
        out.push('{');
        for (index, (key, value)) in fields.iter().enumerate() {
          if index > 0 {
            out.push(',');
          }
          Self::render_text(key, out);
          out.push(':');
          value.render_into(out);
        }
        out.push('}');
      },
    }
  }

  fn render_text(text: &str, out: &mut String) {
    out.push('"');
    for character in text.chars() {
      match character {
        | '"' => out.push_str("\\\""),
        | '\\' => out.push_str("\\\\"),
        | '\n' => out.push_str("\\n"),
        | '\r' => out.push_str("\\r"),
        | '\t' => out.push_str("\\t"),
        | control if control.is_control() => out.push_str(&format!("\\u{:04x}", u32::from(control))),
        | other => out.push(other),
      }
    }
    out.push('"');
  }
}

struct Reader<'a> {
  rest: &'a str,
}

impl Reader<'_> {
  fn unexpected(&self) -> String {
    match self.rest.chars().next() {
      | Some(character) => format!("unexpected character [{}]", character.escape_debug()),
      | None => String::from("unexpected end of input"),
    }
  }

  fn skip_whitespace(&mut self) {
    self.rest = self.rest.trim_start_matches([' ', '\t', '\r', '\n']);
  }

  /// Takes `token` when it comes next, after any whitespace.
  fn takes(&mut self, token: char) -> bool {
    self.skip_whitespace();
    let rest = self.rest.strip_prefix(token);
    self.rest = rest.unwrap_or(self.rest);
    rest.is_some()
  }

  fn expect(&mut self, token: char) -> Result<(), String> {
    if self.takes(token) {
      Ok(())
    } else {
      Err(self.unexpected())
    }
  }

  fn value(&mut self, depth: usize) -> Result<ConfigJson, String> {
    ConfigJson::check_depth(depth)?;
    if self.takes('{') {
      return self.object(depth);
    }
    if self.takes('[') {
      return self.list(depth);
    }
    if self.takes('"') {
      return self.text().map(ConfigJson::Text);
    }
    self.literal()
  }

  fn object(&mut self, depth: usize) -> Result<ConfigJson, String> {
    let mut fields = BTreeMap::new();
    if self.takes('}') {
      return Ok(ConfigJson::Object(fields));
    }
    loop {
      self.expect('"')?;
      let key = self.text()?;
      self.expect(':')?;
      let value = self.value(depth + 1)?;
      if fields.contains_key(&key) {
        return Err(format!("duplicate key [{key}]"));
      }
      fields.insert(key, value);
      if !self.takes(',') {
        self.expect('}')?;
        return Ok(ConfigJson::Object(fields));
      }
    }
  }

  fn list(&mut self, depth: usize) -> Result<ConfigJson, String> {
    let mut items = Vec::new();
    if self.takes(']') {
      return Ok(ConfigJson::List(items));
    }
    loop {
      items.push(self.value(depth + 1)?);
      if !self.takes(',') {
        self.expect(']')?;
        return Ok(ConfigJson::List(items));
      }
    }
  }

  fn literal(&mut self) -> Result<ConfigJson, String> {
    let end = self.rest.find([',', '}', ']', ' ', '\t', '\r', '\n']).unwrap_or(self.rest.len());
    let (word, rest) = self.rest.split_at(end);
    let value = match word {
      | "null" => ConfigJson::Null,
      | "true" | "false" => ConfigJson::Literal(String::from(word)),
      | _ if ConfigJson::is_number(word) => ConfigJson::Literal(String::from(word)),
      | _ => return Err(self.unexpected()),
    };
    self.rest = rest;
    Ok(value)
  }

  /// Reads a string whose opening quote is taken.
  fn text(&mut self) -> Result<String, String> {
    let mut text = String::new();
    loop {
      match self.character()? {
        | '"' => return Ok(text),
        | '\\' => text.push(self.escaped()?),
        | control if u32::from(control) < 0x20 => return Err(String::from("unescaped control character in a string")),
        | other => text.push(other),
      }
    }
  }

  fn character(&mut self) -> Result<char, String> {
    let mut characters = self.rest.chars();
    let character = characters.next().ok_or_else(|| self.unexpected())?;
    self.rest = characters.as_str();
    Ok(character)
  }

  fn escaped(&mut self) -> Result<char, String> {
    match self.character()? {
      | same @ ('"' | '\\' | '/') => Ok(same),
      | 'b' => Ok('\u{8}'),
      | 'f' => Ok('\u{c}'),
      | 'n' => Ok('\n'),
      | 'r' => Ok('\r'),
      | 't' => Ok('\t'),
      | 'u' => self.unicode(),
      | other => Err(format!("unknown escape [\\{}]", other.escape_debug())),
    }
  }

  /// Reads the digits of `\u`, and the second half of a surrogate pair.
  fn unicode(&mut self) -> Result<char, String> {
    let first = self.code_unit()?;
    let mut units = [first, 0];
    let mut length = 1;
    if (0xD800..0xDC00).contains(&first) {
      if let Some(rest) = self.rest.strip_prefix("\\u") {
        self.rest = rest;
        units[1] = self.code_unit()?;
        length = 2;
      }
    }
    match char::decode_utf16(units[..length].iter().copied()).next() {
      | Some(Ok(character)) => Ok(character),
      | _ => Err(String::from("unpaired surrogate in a string")),
    }
  }

  fn code_unit(&mut self) -> Result<u16, String> {
    let invalid = || String::from("invalid unicode escape");
    let (digits, rest) = self.rest.split_at_checked(4).ok_or_else(invalid)?;
    if !digits.bytes().all(|digit| digit.is_ascii_hexdigit()) {
      return Err(invalid());
    }
    self.rest = rest;
    u16::from_str_radix(digits, 16).map_err(|_| invalid())
  }
}
