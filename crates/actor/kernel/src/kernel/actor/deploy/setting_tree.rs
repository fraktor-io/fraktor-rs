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
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::str::Chars;

use fraktor_actor_kernel_domain::actor::{DeploySetting, SettingShadowing, SettingShape};

use super::deployment_value::DeploymentValue;

/// An object of a configuration, whose values know the paths they were written under.
///
/// `Config.withFallback` merges two objects key by key, and takes any other value of the preferred
/// configuration whole: it hides what the fallback has at its path and beneath it (`Deployer.scala:112`). When
/// one of the two waits for a substitution, both are kept until it is resolved.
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

  fn insert(&mut self, parts: &[String], path: String, value: DeploymentValue) {
    let Some((key, rest)) = parts.split_first() else {
      return;
    };
    let is_object = !rest.is_empty() || matches!(&value, DeploymentValue::Object(fields) if fields.is_empty());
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
        object.insert(rest, path, value);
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
    let Some((key, rest)) = path.split_first() else {
      return;
    };
    let Some(node) = self.nodes.get_mut(*key) else {
      return;
    };
    match SettingShadowing::decide(Some(SettingShape::on_path(rest.is_empty(), is_object)), node.shape()) {
      | SettingShadowing::Visible => {},
      | SettingShadowing::Hidden => {
        self.nodes.remove(*key);
      },
      | SettingShadowing::Merged => {
        if let Node::Object(object) = node {
          object.yield_to(rest, is_object);
        }
      },
    }
  }

  /// The keys of `path`, which dots separate. A key in quotes is a JSON string and may hold dots.
  fn parts(path: &str) -> Option<Vec<String>> {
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
