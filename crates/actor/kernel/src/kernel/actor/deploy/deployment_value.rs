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

use alloc::{collections::BTreeMap, string::String, vec, vec::Vec};

use fraktor_actor_kernel_domain::actor::MergeShape;

use super::deployment_value_error::DeploymentValueError;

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
  /// A number as written, so that [`as_text`](Self::as_text) gives `1.50` for `1.50`.
  Number(String),
  /// A text, also when it reads as a number.
  Text(String),
  /// A list, whose items may have different types.
  List(Vec<DeploymentValue>),
  /// An object in a list, or one without keys. The keys of any other object have their own paths in the
  /// section.
  Object(BTreeMap<String, DeploymentValue>),
  /// A value that is not resolved, as HOCON: a substitution such as `${b}`, or a concatenation with one such as
  /// `${?a}[1]`.
  Substitution(String),
  /// The values of one key, the lowest first, when a substitution among them decides how they are merged. An
  /// object over `${b}` merges with it only if that is an object too.
  DelayedMerge(Vec<DeploymentValue>),
}

impl DeploymentValue {
  /// The value as a text, as `Config.getString` gives it: numbers and booleans too, but no `null`, list, or
  /// object.
  ///
  /// # Errors
  ///
  /// Returns [`DeploymentValueError::NotResolved`] when the value waits for a substitution.
  pub fn as_text(&self) -> Result<Option<&str>, DeploymentValueError> {
    match self {
      | Self::Boolean(true) => Ok(Some("true")),
      | Self::Boolean(false) => Ok(Some("false")),
      | Self::Number(text) | Self::Text(text) => Ok(Some(text)),
      | Self::Null | Self::List(_) | Self::Object(_) => Ok(None),
      | Self::Substitution(_) | Self::DelayedMerge(_) => Err(DeploymentValueError::NotResolved),
    }
  }

  /// This value over `fallback`, where at least one of them may wait for a substitution. A resolved value that is
  /// no object hides everything below it.
  pub(super) fn over(self, fallback: Self) -> Self {
    let lowest = match &self {
      | Self::DelayedMerge(layers) => layers.first().map(Self::merge_shape),
      | _ => None,
    };
    if self.merge_shape().hides_fallback(lowest) {
      return self;
    }
    let mut layers = fallback.into_layers();
    layers.extend(self.into_layers());
    Self::DelayedMerge(layers)
  }

  const fn merge_shape(&self) -> MergeShape {
    match self {
      | Self::Null | Self::Boolean(_) | Self::Number(_) | Self::Text(_) | Self::List(_) => MergeShape::Scalar,
      | Self::Object(_) => MergeShape::Object,
      | Self::Substitution(_) => MergeShape::Substitution,
      | Self::DelayedMerge(_) => MergeShape::DelayedMerge,
    }
  }

  pub(super) const fn is_unresolved(&self) -> bool {
    matches!(self, Self::Substitution(_) | Self::DelayedMerge(_))
  }

  /// Whether this value, or one inside it, waits for a substitution.
  pub(super) fn holds_unresolved(&self) -> bool {
    match self {
      | Self::List(items) => items.iter().any(Self::holds_unresolved),
      | Self::Object(fields) => fields.values().any(Self::holds_unresolved),
      | value => value.is_unresolved(),
    }
  }

  fn into_layers(self) -> Vec<Self> {
    match self {
      | Self::DelayedMerge(layers) => layers,
      | value => vec![value],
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
