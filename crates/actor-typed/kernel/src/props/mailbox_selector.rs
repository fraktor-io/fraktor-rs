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

//! The choice of the mailbox of a typed actor.

use alloc::string::String;

/// The mailbox a typed actor runs on.
///
/// Mirrors `org.apache.pekko.actor.typed.MailboxSelector`
/// (`Props.scala:206-235`) and its two implementations in `PropsImpl`. A
/// selector is also [`Props`](crate::props::Props), through `From`, as
/// Pekko's `MailboxSelector` extends `Props`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MailboxSelector {
  /// A mailbox that holds at most `capacity` messages and sends any
  /// message beyond that to dead letters without waiting.
  ///
  /// Mirrors `BoundedMailboxSelector`.
  Bounded(usize),
  /// The mailbox configured under the absolute id `path`.
  ///
  /// Mirrors `MailboxFromConfigSelector`.
  FromConfig(String),
}

impl MailboxSelector {
  /// The id of the mailbox of typed actors that select none.
  ///
  /// Mirrors `pekko.actor.typed.default-mailbox` of actor-typed's
  /// `reference.conf`.
  pub const DEFAULT_MAILBOX_ID: &'static str = "pekko.actor.typed.default-mailbox";

  /// Selects the default mailbox of typed actors.
  ///
  /// Mirrors `MailboxSelector.default()`, which is
  /// `fromConfig("pekko.actor.typed.default-mailbox")`.
  pub fn default_mailbox() -> Self {
    Self::from_config(Self::DEFAULT_MAILBOX_ID)
  }

  /// Selects a mailbox that holds at most `capacity` messages; any message
  /// beyond that goes to dead letters.
  ///
  /// Mirrors `MailboxSelector.bounded(capacity)`.
  pub fn bounded(capacity: usize) -> Self {
    Self::Bounded(capacity)
  }

  /// Selects the mailbox configured under the absolute id `path`.
  ///
  /// Mirrors `MailboxSelector.fromConfig(path)`.
  pub fn from_config(path: impl Into<String>) -> Self {
    Self::FromConfig(path.into())
  }
}
