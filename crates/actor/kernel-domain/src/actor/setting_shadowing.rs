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

//! What layering one configuration over another does at one key.

#[cfg(test)]
#[path = "setting_shadowing_test.rs"]
mod tests;

use super::SettingShape;

/// What becomes of the fallback's value at a key of `preferred.withFallback(fallback)`.
///
/// `Deploy.withFallback` layers two configurations with `config.withFallback(other.config)`
/// (`Deployer.scala:112`). It merges two objects key by key, and takes any other value of the
/// preferred configuration whole, `null` too.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum SettingShadowing {
  /// The preferred configuration does not hold the key, so the fallback's value stays.
  Visible,
  /// Both hold an object, so the keys beneath decide.
  Merged,
  /// The preferred value hides the fallback's value and everything beneath it.
  Hidden,
}

impl SettingShadowing {
  /// Decides what becomes of the fallback's value at a key.
  ///
  /// `preferred` is what the preferred configuration holds at the key, `None` when it does not hold
  /// the key. `fallback` is what the fallback holds there.
  #[must_use]
  pub const fn decide(preferred: Option<SettingShape>, fallback: SettingShape) -> Self {
    match (preferred, fallback) {
      | (None, _) => Self::Visible,
      | (Some(SettingShape::Object), SettingShape::Object) => Self::Merged,
      | (Some(_), _) => Self::Hidden,
    }
  }
}
