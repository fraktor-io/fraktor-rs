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

//! The value of `pool-dispatcher.mailbox` in a balancing pool deployment.

use super::PoolMailboxDecision;

#[cfg(test)]
#[path = "pool_mailbox_setting_test.rs"]
mod tests;

/// What the deployment stores at the mailbox path, before the dispatcher reads it.
pub enum PoolMailboxSetting<'a> {
  /// No value at the path itself. A merged object stores its fields at child paths.
  Missing {
    /// Whether the path has any child keys.
    has_children: bool,
  },
  /// An explicit null.
  Null,
  /// A boolean scalar.
  Boolean(bool),
  /// A number with its original spelling.
  Number(&'a str),
  /// A string, including an empty name.
  Text(&'a str),
  /// A list of values.
  List,
  /// An object stored at the path itself.
  Object,
  /// A substitution awaiting resolution.
  Substitution,
  /// A merge awaiting resolution of a substitution.
  DelayedMerge,
}

impl<'a> PoolMailboxSetting<'a> {
  /// Applies `hasPath` and `getString` before mailbox lookup (`Dispatchers.scala:341-354`).
  #[must_use]
  pub const fn classify(self) -> PoolMailboxDecision<'a> {
    match self {
      | Self::Missing { has_children: false } | Self::Null => PoolMailboxDecision::DefaultQueue,
      | Self::Boolean(true) => PoolMailboxDecision::Named("true"),
      | Self::Boolean(false) => PoolMailboxDecision::Named("false"),
      | Self::Number(name) | Self::Text(name) => PoolMailboxDecision::Named(name),
      | Self::Missing { has_children: true } | Self::List | Self::Object => PoolMailboxDecision::WrongType,
      | Self::Substitution | Self::DelayedMerge => PoolMailboxDecision::NotResolved,
    }
  }
}
