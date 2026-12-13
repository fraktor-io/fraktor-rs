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

//! A setting a deployment gives or leaves unset.

use alloc::string::String;

#[cfg(test)]
#[path = "deploy_setting_test.rs"]
mod tests;

/// A setting a deployment gives or leaves unset, with the value it gives.
///
/// Pekko marks an unset setting of a `Deploy` with a sentinel:
/// `NoDispatcherGiven` and `NoMailboxGiven` (the empty string), `NoScopeGiven`,
/// and a key its `config` does not hold. Layering one deployment over another
/// takes each setting from the deployment that gives it (`Deploy.withFallback`,
/// `Deployer.scala:109-117`), which [`with_fallback`](Self::with_fallback) does.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum DeploySetting<T> {
  /// The deployment leaves the setting unset.
  NotGiven,
  /// The deployment gives the setting this value.
  Given(T),
}

impl<T> DeploySetting<T> {
  /// Returns this setting when it is given, and `fallback` when it is not.
  ///
  /// Mirrors one member of `Deploy.withFallback` (`Deployer.scala:112-116`):
  /// `if (dispatcher == NoDispatcherGiven) other.dispatcher else dispatcher`,
  /// the same for the mailbox, `NoScopeGiven.withFallback(other) = other` and
  /// `LocalScope.withFallback(other) = this` (`Deployer.scala:203, 214`), and,
  /// key by key, `config.withFallback(other.config)`.
  #[must_use]
  pub fn with_fallback(self, fallback: Self) -> Self {
    match self {
      | Self::NotGiven => fallback,
      | given @ Self::Given(_) => given,
    }
  }

  /// Returns this setting layered over `fallback` for a key whose value is
  /// an object: when both give the object, `layer` layers this object over
  /// the fallback's key by key; otherwise as [`with_fallback`](Self::with_fallback).
  ///
  /// Mirrors `Config.withFallback`, which merges two objects at a path
  /// rather than keeping the preferred one whole (`Deployer.scala:112`).
  #[must_use]
  pub fn with_fallback_nested(self, fallback: Self, layer: impl FnOnce(T, T) -> T) -> Self {
    match (self, fallback) {
      | (Self::Given(mine), Self::Given(theirs)) => Self::Given(layer(mine, theirs)),
      | (Self::NotGiven, fallback) => fallback,
      | (given, Self::NotGiven) => given,
    }
  }

  /// Returns the value given, or `None` when the setting is unset.
  #[must_use]
  pub const fn given(&self) -> Option<&T> {
    match self {
      | Self::NotGiven => None,
      | Self::Given(value) => Some(value),
    }
  }

  /// Returns the value given, or `default` when the setting is unset: the
  /// value a key of a configuration reads once its defaults are filled in.
  #[must_use]
  pub const fn given_or<'a>(&'a self, default: &'a T) -> &'a T {
    match self {
      | Self::NotGiven => default,
      | Self::Given(value) => value,
    }
  }
}

impl<T> Default for DeploySetting<T> {
  /// An unset setting, as `Deploy()` leaves every setting (`Deployer.scala:38-45`).
  fn default() -> Self {
    Self::NotGiven
  }
}

impl<T> From<T> for DeploySetting<T> {
  /// The setting given `value`, so that a deployment is written as
  /// `Deploy { dispatcher: String::from("my-dispatcher").into(), ..Deploy::default() }`.
  fn from(value: T) -> Self {
    Self::Given(value)
  }
}

impl From<&str> for DeploySetting<String> {
  /// The dispatcher or mailbox name given as written, so that a deployment is
  /// written as `Deploy { dispatcher: "my-dispatcher".into(), ..Deploy::default() }`.
  fn from(name: &str) -> Self {
    Self::Given(String::from(name))
  }
}

impl DeploySetting<String> {
  /// The dispatcher or mailbox name of a deployment: the empty name is
  /// `NoDispatcherGiven` or `NoMailboxGiven` (`Deployer.scala:29-30`), so it
  /// is unset.
  #[must_use]
  pub fn name(self) -> Self {
    match self {
      | Self::Given(name) if name.is_empty() => Self::NotGiven,
      | other => other,
    }
  }
}
