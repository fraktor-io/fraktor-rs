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

//! A configuration that crosses the wire.

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_kernel::kernel::{
  actor::deploy::DeploymentValue,
  serialization::{SerializationError, SerializationErrorKind},
};

use fraktor_config_kernel::{
  value::{ConfigValue, Unresolved},
  Config as Hocon,
};
use fraktor_remote_domain::remote_deployment::wire_config_eq;

use super::config_json::ConfigJson;

/// What a `com.typesafe.config.Config` is on the wire: the values under its keys, whatever they mean.
///
/// Nothing checks a value against the settings that this workspace knows, as in
/// `MiscMessageSerializer.scala:177-179, 553-556`. A constructor argument of a remote deployment may
/// be one. The `Config` of a deployment itself is read as a
/// [`DeploymentSection`](fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection) when the
/// deployment is.
///
/// Two of them are equal when they are the same on the wire, as with `Config.equals`: the number `2.0` equals `2`,
/// and the text `"2"` does not.
#[derive(Clone, Debug, Default)]
pub struct Config {
  root: BTreeMap<String, DeploymentValue>,
}

impl Config {
  /// Creates a configuration with the values of `root`. A key is one name, also when it holds a dot.
  #[must_use]
  pub const fn new(root: BTreeMap<String, DeploymentValue>) -> Self {
    Self { root }
  }

  /// The values under the keys of the root, which are objects for nested keys.
  #[must_use]
  pub const fn root(&self) -> &BTreeMap<String, DeploymentValue> {
    &self.root
  }

  /// Writes the JSON of `ConfigRenderOptions.concise`.
  pub(in crate::kernel::serialization) fn encode(&self) -> Result<Vec<u8>, SerializationError> {
    Self::encode_root(&self.root)
  }

  fn encode_root(root: &BTreeMap<String, DeploymentValue>) -> Result<Vec<u8>, SerializationError> {
    let json = ConfigJson::from_root(root).map_err(|reason| Self::malformed(&reason))?;
    Ok(ConfigJson::Object(json).render().into_bytes())
  }

  /// Reads HOCON, in which every `include` is an empty object (`WireConfig.scala:61-82`): a peer cannot make
  /// this node read a file or ask a server. A substitution stays unresolved (`MiscMessageSerializer.scala:553-556`),
  /// and reading its value fails.
  pub(in crate::kernel::serialization) fn decode(bytes: &[u8]) -> Result<Self, SerializationError> {
    if bytes.is_empty() {
      return Ok(Self::default());
    }
    let hocon = Hocon::parse_str_ignoring_includes(&String::from_utf8_lossy(bytes))
      .map_err(|error| Self::malformed(&error.to_string()))?;
    Self::read_fields(hocon.root().entries(), 0).map(Self::new).map_err(|reason| Self::malformed(&reason))
  }

  /// `depth` counts the objects and lists around `fields`.
  fn read_fields(
    fields: &BTreeMap<String, ConfigValue>,
    depth: usize,
  ) -> Result<BTreeMap<String, DeploymentValue>, String> {
    fields.iter().map(|(key, value)| Ok((key.clone(), Self::read_value(value, depth + 1)?))).collect()
  }

  fn read_value(value: &ConfigValue, depth: usize) -> Result<DeploymentValue, String> {
    ConfigJson::check_depth(depth)?;
    Ok(match value {
      | ConfigValue::Null(_) => DeploymentValue::Null,
      | ConfigValue::Bool(flag, _) => DeploymentValue::Boolean(*flag),
      | ConfigValue::Int(number, _) => DeploymentValue::Number(number.to_string()),
      | ConfigValue::BigInt(number, _) => {
        let text = String::from(number.source_text());
        // An integer beyond 64 bits is a text to `Config`.
        if text.parse::<i64>().is_ok() {
          DeploymentValue::Number(text)
        } else {
          DeploymentValue::Text(text)
        }
      },
      | ConfigValue::Double(number, _) => {
        DeploymentValue::Number(number.source_text().map_or_else(|| number.to_string(), String::from))
      },
      | ConfigValue::String(text, _) => DeploymentValue::Text(text.clone()),
      | ConfigValue::List(items, _) => {
        DeploymentValue::List(items.iter().map(|item| Self::read_value(item, depth + 1)).collect::<Result<_, _>>()?)
      },
      | ConfigValue::Object(object) => DeploymentValue::Object(Self::read_fields(object.entries(), depth)?),
      | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => DeploymentValue::DelayedMerge(
        layers.iter().rev().map(|layer| Self::read_value(layer, depth)).collect::<Result<_, _>>()?,
      ),
      | ConfigValue::Unresolved(_) => ConfigJson::substitution(&value.render_json(), depth)?.into_value(),
    })
  }

  pub(super) fn malformed(reason: &str) -> SerializationError {
    SerializationError::new(SerializationErrorKind::NotSerializable, format!("Invalid Config: {reason}"))
  }
}

impl PartialEq for Config {
  fn eq(&self, other: &Self) -> bool {
    wire_config_eq(&self.root, &other.root, Self::encode_root)
  }
}
