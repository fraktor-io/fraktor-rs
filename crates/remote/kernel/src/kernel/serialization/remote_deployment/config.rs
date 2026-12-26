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

use alloc::{collections::BTreeMap, format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::deploy::DeploymentValue,
  serialization::{SerializationError, SerializationErrorKind},
};

use super::config_json::ConfigJson;

/// What a `com.typesafe.config.Config` is on the wire: the values under its keys, whatever they mean.
///
/// Nothing checks a value against the settings that this workspace knows, as in
/// `MiscMessageSerializer.scala:177-179, 553-556`. A constructor argument of a remote deployment may
/// be one. The `Config` of a deployment itself is read as a
/// [`DeploymentSection`](fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection) when the
/// deployment is.
#[derive(Clone, Debug, Default, PartialEq)]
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
    let json = ConfigJson::from_fields(&self.root).map_err(|reason| Self::malformed(&reason))?;
    Ok(ConfigJson::Object(json).render().into_bytes())
  }

  pub(in crate::kernel::serialization) fn decode(bytes: &[u8]) -> Result<Self, SerializationError> {
    if bytes.is_empty() {
      return Ok(Self::default());
    }
    match ConfigJson::parse(&String::from_utf8_lossy(bytes)).map_err(|reason| Self::malformed(&reason))? {
      | ConfigJson::Object(fields) => Ok(Self::new(ConfigJson::into_values(fields))),
      | _ => Err(Self::malformed("the root is no object")),
    }
  }

  pub(super) fn malformed(reason: &str) -> SerializationError {
    SerializationError::new(SerializationErrorKind::NotSerializable, format!("Invalid Config: {reason}"))
  }
}
