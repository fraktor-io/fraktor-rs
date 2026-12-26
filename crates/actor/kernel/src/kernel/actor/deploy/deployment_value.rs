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

//! A value of a deployment section that no field of the section holds.

use alloc::{collections::BTreeMap, string::String, vec::Vec};

/// The value of a key in [`DeploymentSection::settings`](super::DeploymentSection::settings), with the type
/// that it has in the configuration.
///
/// Mirrors what `Config.getValue` answers for a key of `Deploy.config` (`Deployer.scala:70`).
#[derive(Clone, PartialEq, Debug)]
pub enum DeploymentValue {
  /// `null`, which hides the value of a fallback.
  Null,
  /// `true` or `false`.
  Boolean(bool),
  /// A number as written, so that `1.50` stays `1.50`.
  Number(String),
  /// A text, also when it reads as a number.
  Text(String),
  /// A list, whose items may have different types.
  List(Vec<DeploymentValue>),
  /// An object in a list, or one without keys. The keys of any other object have their own paths in the
  /// section.
  Object(BTreeMap<String, DeploymentValue>),
}

impl DeploymentValue {
  /// The value as a text, as `Config.getString` gives it: numbers and booleans too, but no `null`, list, or
  /// object.
  #[must_use]
  pub fn as_text(&self) -> Option<&str> {
    match self {
      | Self::Boolean(true) => Some("true"),
      | Self::Boolean(false) => Some("false"),
      | Self::Number(text) | Self::Text(text) => Some(text),
      | Self::Null | Self::List(_) | Self::Object(_) => None,
    }
  }
}

impl From<String> for DeploymentValue {
  fn from(text: String) -> Self {
    Self::Text(text)
  }
}

impl From<&str> for DeploymentValue {
  fn from(text: &str) -> Self {
    Self::Text(String::from(text))
  }
}
