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
use core::slice;

use fraktor_actor_kernel::kernel::actor::deploy::DeploymentValue;
use fraktor_config_kernel::{
  value::{ConfigValue, Origin, Unresolved},
  Config as Hocon,
};

/// One value of a configuration.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum ConfigJson {
  /// `null`, which unsets a key.
  Null,
  /// A number, `true`, or `false`, as written. A number is rendered as its value, `1.50` as `1.5`.
  Literal(String),
  Text(String),
  List(Vec<ConfigJson>),
  Object(BTreeMap<String, ConfigJson>),
  /// A value that is not resolved, as HOCON.
  Substitution(String),
  /// The values of one key, the lowest first, which are merged when they are resolved. The key is written once
  /// for each.
  Merge(Vec<ConfigJson>),
}

impl ConfigJson {
  /// Nothing nested deeper than this is read or written: a peer cannot make this side recurse further, and
  /// what this side writes it can read.
  const MAX_DEPTH: usize = 32;

  /// Reads the JSON string at the start of `text`, and gives what follows it as well.
  pub(super) fn parse_leading_text(text: &str) -> Result<(String, &str), String> {
    let mut reader = Reader { rest: text };
    if reader.character()? != '"' {
      return Err(String::from("expected a quoted string"));
    }
    Ok((reader.text()?, reader.rest))
  }

  /// `text` as a number, which no name of `f64` such as `-inf` is.
  fn number(text: &str) -> Option<ConfigValue> {
    ConfigValue::from_number_text(text, Origin::new("wire", 1))
  }

  /// Reads `text` as a value that waits for a substitution. It is written again from what was read, so that
  /// a comment in `text` hides nothing after it.
  pub(super) fn substitution(text: &str, depth: usize) -> Result<Self, String> {
    let none = || format!("[{text}] is no substitution");
    let hocon = Hocon::parse_str(&format!("x = {text}")).map_err(|error| format!("{}: {error}", none()))?;
    let entries = hocon.root().entries();
    match entries.get("x") {
      | Some(ConfigValue::Unresolved(Unresolved::DelayedMerge(..))) => Err(none()),
      | Some(value @ ConfigValue::Unresolved(_)) if entries.len() == 1 => {
        Self::check_levels(value, depth)?;
        Ok(Self::Substitution(value.render_json()))
      },
      | _ => Err(none()),
    }
  }

  /// Checks the depth of every value in `value`, which is at `depth`.
  fn check_levels(value: &ConfigValue, depth: usize) -> Result<(), String> {
    Self::check_depth(depth)?;
    match value {
      | ConfigValue::List(items, _) => items.iter().try_for_each(|item| Self::check_levels(item, depth + 1)),
      | ConfigValue::Object(object) => {
        object.entries().values().try_for_each(|value| Self::check_levels(value, depth + 1))
      },
      | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => {
        parts.iter().try_for_each(|part| Self::check_levels(part.value(), depth))
      },
      | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => {
        layers.iter().try_for_each(|layer| Self::check_levels(layer, depth))
      },
      | _ => Ok(()),
    }
  }

  pub(super) fn check_depth(depth: usize) -> Result<(), String> {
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
      | DeploymentValue::Number(number) if Self::number(number).is_some() => Self::Literal(number.clone()),
      | DeploymentValue::Number(other) => return Err(format!("[{other}] is no number")),
      | DeploymentValue::Text(text) => Self::Text(text.clone()),
      | DeploymentValue::List(items) if items.iter().any(|item| matches!(item, DeploymentValue::DelayedMerge(_))) => {
        return Err(String::from("a list holds a merge"));
      },
      | DeploymentValue::List(items) => Self::List(items.iter().map(nested).collect::<Result<_, _>>()?),
      | DeploymentValue::Object(fields) => Self::Object(Self::from_fields(fields, depth)?),
      | DeploymentValue::Substitution(text) => Self::substitution(text, depth)?,
      | DeploymentValue::DelayedMerge(layers)
        if layers.is_empty() || layers.iter().any(|layer| matches!(layer, DeploymentValue::DelayedMerge(_))) =>
      {
        return Err(String::from("a merge holds no value, or another merge"));
      },
      | DeploymentValue::DelayedMerge(layers) => {
        Self::Merge(layers.iter().map(|layer| Self::from_value(layer, depth)).collect::<Result<_, _>>()?)
      },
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
      | Self::Substitution(text) => DeploymentValue::Substitution(text),
      | Self::Merge(layers) => DeploymentValue::DelayedMerge(layers.into_iter().map(Self::into_value).collect()),
    }
  }

  /// The text of a leaf that is no list.
  pub(super) fn scalar(&self) -> Option<&str> {
    match self {
      | Self::Literal(text) | Self::Text(text) => Some(text),
      | _ => None,
    }
  }

  /// The values that are written under the key of this one.
  fn layers(&self) -> &[Self] {
    match self {
      | Self::Merge(layers) => layers,
      | value => slice::from_ref(value),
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
      | Self::Literal(text) => match Self::number(text) {
        | Some(number) => out.push_str(&number.render_json()),
        | None => out.push_str(text),
      },
      | Self::Substitution(text) => out.push_str(text),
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
      | Self::Merge(layers) => layers.iter().for_each(|layer| layer.render_into(out)),
      | Self::Object(fields) => {
        out.push('{');
        let values = fields.iter().flat_map(|(key, value)| value.layers().iter().map(move |layer| (key, layer)));
        for (index, (key, value)) in values.enumerate() {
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
    let character = characters.next().ok_or_else(|| String::from("unexpected end of input"))?;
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
