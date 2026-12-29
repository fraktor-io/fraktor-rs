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

//! The settings of a section as the objects that their paths name.

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::str::Chars;

use fraktor_actor_domain::actor::{DeploySetting, MergeShape, SettingRetention, SettingShadowing, SettingShape};

use super::{
  deployment_value::DeploymentValue, deployment_value_error::DeploymentValueError, typed_setting::TypedSetting,
};

/// An object of a configuration, whose values know the paths they were written under.
///
/// `Config.withFallback` merges two objects key by key, and takes any other value of the preferred
/// configuration whole: it hides what the fallback has at its path and beneath it (`Deployer.scala:112`). When
/// one of the two waits for a substitution, both are kept until it is resolved.
///
/// Two of them are equal when they hold equal values under the same keys. How a path was written does not count.
#[derive(Default)]
pub(super) struct SettingTree {
  /// The path of an object that is written without keys.
  written: Option<String>,
  nodes: BTreeMap<String, Node>,
}

enum Node {
  Value(String, DeploymentValue),
  Object(SettingTree),
}

impl Node {
  const fn shape(&self) -> SettingShape {
    match self {
      | Self::Value(..) => SettingShape::Value,
      | Self::Object(_) => SettingShape::Object,
    }
  }

  fn holds_unresolved(&self) -> bool {
    match self {
      | Self::Value(_, value) => value.holds_unresolved(),
      | Self::Object(object) => object.nodes.values().any(Self::holds_unresolved),
    }
  }

  const fn merge_shape(&self) -> MergeShape {
    match self {
      | Self::Value(_, value) => value.merge_shape(),
      | Self::Object(_) => MergeShape::Object,
    }
  }

  fn reads_as(&self, field: &dyn TypedSetting) -> bool {
    match self {
      | Self::Value(_, value) => field.reads_from(value),
      | Self::Object(_) => field.reads_from(&DeploymentValue::Object(BTreeMap::new())),
    }
  }

  fn with_fallback(self, fallback: Self) -> Self {
    match (self, fallback) {
      | (Self::Object(preferred), Self::Object(fallback)) => Self::Object(preferred.with_fallback(fallback)),
      | (Self::Value(path, value), fallback) if value.is_unresolved() => {
        Self::Value(path, value.over(fallback.into_value()))
      },
      | (Self::Object(object), Self::Value(path, fallback)) if fallback.is_unresolved() => {
        Self::Value(path, Self::Object(object).into_value().over(fallback))
      },
      | (preferred, _) => preferred,
    }
  }

  fn into_value(self) -> DeploymentValue {
    match self {
      | Self::Value(_, value) => value,
      | Self::Object(object) => {
        DeploymentValue::Object(object.nodes.into_iter().map(|(key, node)| (key, node.into_value())).collect())
      },
    }
  }
}

impl PartialEq for Node {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Value(_, left), Self::Value(_, right)) => left == right,
      | (Self::Object(left), Self::Object(right)) => left == right,
      | (Self::Value(..) | Self::Object(_), _) => false,
    }
  }
}

impl PartialEq for SettingTree {
  fn eq(&self, other: &Self) -> bool {
    self.nodes == other.nodes
  }
}

impl SettingTree {
  pub(super) fn from_settings(settings: BTreeMap<String, DeploymentValue>) -> Self {
    let mut tree = Self::default();
    for (path, value) in settings {
      // A path that names no key stays one key of its own.
      let parts = Self::parts(&path).unwrap_or_else(|| vec![path.clone()]);
      tree.insert(&parts, path, value);
    }
    tree
  }

  pub(super) fn into_settings(self) -> BTreeMap<String, DeploymentValue> {
    let mut settings = BTreeMap::new();
    self.collect(&mut settings);
    settings
  }

  fn collect(self, settings: &mut BTreeMap<String, DeploymentValue>) {
    if let (true, Some(path)) = (self.nodes.is_empty(), self.written) {
      settings.insert(path, DeploymentValue::Object(BTreeMap::new()));
    }
    for node in self.nodes.into_values() {
      match node {
        | Node::Value(path, value) => {
          settings.insert(path, value);
        },
        | Node::Object(object) => object.collect(settings),
      }
    }
  }

  /// Inserts `value`. The keys of an object get paths of their own.
  fn insert(&mut self, parts: &[String], path: String, value: DeploymentValue) {
    match value {
      | DeploymentValue::Object(fields) if !fields.is_empty() => {
        for (key, field) in fields {
          let field_path = format!("{path}.{}", Self::part(&key));
          self.insert(&[parts, &[key]].concat(), field_path, field);
        }
      },
      | value => self.insert_leaf(parts, path, value),
    }
  }

  fn insert_leaf(&mut self, parts: &[String], path: String, value: DeploymentValue) {
    let Some((key, rest)) = parts.split_first() else {
      return;
    };
    let is_object = !rest.is_empty() || matches!(value, DeploymentValue::Object(_));
    if !is_object {
      self.nodes.insert(key.clone(), Node::Value(path, value));
      return;
    }
    let node = self.nodes.entry(key.clone()).or_insert_with(|| Node::Object(Self::default()));
    if matches!(node, Node::Value(..)) {
      *node = Node::Object(Self::default());
    }
    if let Node::Object(object) = node {
      if rest.is_empty() {
        object.written = Some(path);
      } else {
        object.insert_leaf(rest, path, value);
      }
    }
  }

  pub(super) fn with_fallback(mut self, fallback: Self) -> Self {
    self.written = self.written.or(fallback.written);
    for (key, theirs) in fallback.nodes {
      let mine = self.nodes.remove(&key).map_or(DeploySetting::NotGiven, DeploySetting::Given);
      if let DeploySetting::Given(node) = mine.with_fallback_nested(DeploySetting::Given(theirs), Node::with_fallback) {
        self.nodes.insert(key, node);
      }
    }
    self
  }

  /// Whether a value at `path`, or above it, waits for a substitution. The value at `path` itself counts only
  /// when `at_path` says so.
  pub(super) fn waits(&self, path: &[&str], at_path: bool) -> bool {
    let Some((key, rest)) = path.split_first() else {
      return false;
    };
    match self.nodes.get(*key) {
      | Some(Node::Value(_, value)) => (at_path || !rest.is_empty()) && value.is_unresolved(),
      | Some(Node::Object(object)) => object.waits(rest, at_path),
      | None => false,
    }
  }

  /// Takes the value of a field. What the tree has at `path` stays when the field was read from it, since it is
  /// the same value as it was written, or when it waits for a substitution. The field was set later otherwise.
  pub(super) fn adopt(&mut self, path: &[&str], field: &dyn TypedSetting) {
    let written = self.at(path);
    let reads_as_field = written.is_some_and(|node| node.reads_as(field));
    match SettingRetention::decide(written.map(Node::merge_shape), reads_as_field) {
      | SettingRetention::Kept => {},
      | SettingRetention::Replaced => {
        let parts: Vec<String> = path.iter().copied().map(String::from).collect();
        self.insert(&parts, path.join("."), field.setting());
      },
    }
  }

  fn at(&self, path: &[&str]) -> Option<&Node> {
    let (key, rest) = path.split_first()?;
    match self.nodes.get(*key)? {
      | node if rest.is_empty() => Some(node),
      | Node::Object(object) => object.at(rest),
      | Node::Value(..) => None,
    }
  }

  /// Takes the value out that stands at the keys of `path`, whichever spelling it was written under.
  ///
  /// # Errors
  ///
  /// A value above `path` that is no object: [`DeploymentValueError::NotResolved`] when it waits for a
  /// substitution, and [`DeploymentValueError::NotAnObject`] otherwise.
  pub(super) fn take(&mut self, path: &[&str]) -> Result<Option<DeploymentValue>, DeploymentValueError> {
    let Some((key, rest)) = path.split_first() else {
      return Ok(None);
    };
    match self.nodes.remove(*key) {
      | None => Ok(None),
      | Some(node) if rest.is_empty() => Ok(Some(node.into_value())),
      | Some(Node::Object(mut object)) => object.take(rest),
      | Some(Node::Value(_, value)) if value.is_unresolved() => Err(DeploymentValueError::NotResolved),
      | Some(Node::Value(..)) => Err(DeploymentValueError::NotAnObject),
    }
  }

  /// Whether a fallback's value at `path` is hidden. An object there is merged with an object here.
  pub(super) fn hides(&self, path: &[&str], is_object: bool) -> bool {
    let Some((key, rest)) = path.split_first() else {
      return false;
    };
    let node = self.nodes.get(*key);
    match SettingShadowing::decide(node.map(Node::shape), SettingShape::on_path(rest.is_empty(), is_object)) {
      | SettingShadowing::Visible => false,
      | SettingShadowing::Hidden => true,
      | SettingShadowing::Merged => matches!(node, Some(Node::Object(object)) if object.hides(rest, is_object)),
    }
  }

  /// Drops what a preferred value at `path` hides.
  pub(super) fn yield_to(&mut self, path: &[&str], is_object: bool) {
    self.yield_where(path, is_object, &|_| true);
  }

  /// Drops what a field at `path`, set after the settings were read, replaces and what waits for a substitution.
  /// A resolved value stays, since the field may have been read from it.
  pub(super) fn yield_unresolved_to(&mut self, path: &[&str], is_object: bool) {
    self.yield_where(path, is_object, &Node::holds_unresolved);
  }

  /// Drops the value that a preferred one at `path` hides, when `drops` takes it.
  fn yield_where(&mut self, path: &[&str], is_object: bool, drops: &dyn Fn(&Node) -> bool) {
    let Some((key, rest)) = path.split_first() else {
      return;
    };
    let Some(node) = self.nodes.get_mut(*key) else {
      return;
    };
    match SettingShadowing::decide(Some(SettingShape::on_path(rest.is_empty(), is_object)), node.shape()) {
      | SettingShadowing::Visible => {},
      | SettingShadowing::Hidden => {
        if drops(node) {
          self.nodes.remove(*key);
        }
      },
      | SettingShadowing::Merged => {
        if let Node::Object(object) = node {
          object.yield_where(rest, is_object, drops);
        }
      },
    }
  }

  /// The keys of `path`, which dots separate. A key in quotes is a JSON string and may hold dots.
  pub(super) fn parts(path: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut rest = path;
    loop {
      let after = if let Some(quoted) = rest.strip_prefix('"') {
        let mut characters = quoted.chars();
        parts.push(Self::unquoted(&mut characters)?);
        characters.as_str()
      } else {
        let (part, after) = rest.split_at(rest.find('.').unwrap_or(rest.len()));
        if part.is_empty() {
          return None;
        }
        parts.push(part.to_string());
        after
      };
      if after.is_empty() {
        return Some(parts);
      }
      rest = after.strip_prefix('.')?;
    }
  }

  /// Writes `key` as a part of a path, in quotes when [`parts`](Self::parts) would not read it back otherwise.
  fn part(key: &str) -> String {
    if !key.is_empty() && !key.contains('.') && !key.starts_with('"') {
      return key.to_string();
    }
    let mut part = String::from("\"");
    for character in key.chars() {
      match character {
        | '"' | '\\' => part.extend(['\\', character]),
        | control if control < ' ' => part.push_str(&format!("\\u{:04x}", u32::from(control))),
        | other => part.push(other),
      }
    }
    part.push('"');
    part
  }

  fn unquoted(characters: &mut Chars<'_>) -> Option<String> {
    let mut text = String::new();
    loop {
      match characters.next()? {
        | '"' => return Some(text),
        | '\\' => text.push(Self::escaped(characters)?),
        | other => text.push(other),
      }
    }
  }

  fn escaped(characters: &mut Chars<'_>) -> Option<char> {
    match characters.next()? {
      | same @ ('"' | '\\' | '/') => Some(same),
      | 'b' => Some('\u{8}'),
      | 'f' => Some('\u{c}'),
      | 'n' => Some('\n'),
      | 'r' => Some('\r'),
      | 't' => Some('\t'),
      | 'u' => {
        let first = Self::code_unit(characters)?;
        let mut units = vec![first];
        if (0xD800..0xDC00).contains(&first) {
          *characters = characters.as_str().strip_prefix("\\u")?.chars();
          units.push(Self::code_unit(characters)?);
        }
        char::decode_utf16(units).next()?.ok()
      },
      | _ => None,
    }
  }

  fn code_unit(characters: &mut Chars<'_>) -> Option<u16> {
    let (digits, rest) = characters.as_str().split_at_checked(4)?;
    if !digits.bytes().all(|digit| digit.is_ascii_hexdigit()) {
      return None;
    }
    *characters = rest.chars();
    u16::from_str_radix(digits, 16).ok()
  }
}
