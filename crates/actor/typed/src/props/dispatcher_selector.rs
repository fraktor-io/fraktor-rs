// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The choice of the dispatcher of a typed actor.

use alloc::string::String;

/// The dispatcher a typed actor runs on.
///
/// Mirrors `org.apache.pekko.actor.typed.DispatcherSelector`
/// (`Props.scala:148-200`) and its three implementations in `PropsImpl`
/// (`DispatcherDefault`, `DispatcherFromConfig`, `DispatcherSameAsParent`).
/// A selector is also [`Props`](crate::props::Props), through `From`, as
/// Pekko's `DispatcherSelector` extends `Props`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum DispatcherSelector {
  /// Run the actor on the default `ActorSystem` executor.
  ///
  /// Mirrors `DispatcherDefault`.
  #[default]
  Default,
  /// Look up an executor definition in the `ActorSystem` configuration at
  /// `path`.
  ///
  /// Mirrors `DispatcherFromConfig`.
  FromConfig(String),
  /// Run the actor on the same executor as the parent actor.
  ///
  /// Mirrors `DispatcherSameAsParent`.
  SameAsParent,
}

impl DispatcherSelector {
  /// The config path of the default blocking I/O dispatcher.
  ///
  /// Mirrors `pekko.actor.default-blocking-io-dispatcher` in
  /// `DispatcherSelector.blocking()`.
  pub const DEFAULT_BLOCKING_IO_DISPATCHER: &'static str = "pekko.actor.default-blocking-io-dispatcher";

  /// Selects the default `ActorSystem` executor.
  ///
  /// Mirrors `DispatcherSelector.default()` / `defaultDispatcher()`.
  #[must_use]
  pub fn default_dispatcher() -> Self {
    Self::Default
  }

  /// Selects the default blocking dispatcher configured under
  /// [`Self::DEFAULT_BLOCKING_IO_DISPATCHER`].
  ///
  /// Mirrors `DispatcherSelector.blocking()`.
  #[must_use]
  pub fn blocking() -> Self {
    Self::from_config(Self::DEFAULT_BLOCKING_IO_DISPATCHER)
  }

  /// Selects the executor definition configured under `path`.
  ///
  /// Mirrors `DispatcherSelector.fromConfig(path)`.
  #[must_use]
  pub fn from_config(path: impl Into<String>) -> Self {
    Self::FromConfig(path.into())
  }

  /// Selects the same executor as the parent actor.
  ///
  /// Mirrors `DispatcherSelector.sameAsParent()`.
  #[must_use]
  pub fn same_as_parent() -> Self {
    Self::SameAsParent
  }

  /// Returns a compact discriminant code for pure resolution proofs.
  ///
  /// `1` = `Default`, `2` = `SameAsParent`, `3` = `FromConfig`.
  #[must_use]
  pub const fn kind_code(&self) -> u8 {
    match self {
      | Self::Default => 1,
      | Self::SameAsParent => 2,
      | Self::FromConfig(_) => 3,
    }
  }
}
