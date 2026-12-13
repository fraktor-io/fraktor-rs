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

//! A dispatcher of a system, as a lookup returns it.

use alloc::string::String;

use crate::kernel::dispatch::Throughput;

/// A dispatcher a system knows: its id and the throughput of its mailboxes.
///
/// Mirrors what Pekko's `Dispatchers.lookup` returns
/// (`Dispatchers.scala:149`). Two values are equal when they name the same
/// dispatcher id, after any alias, with the same throughput: equality is of
/// the configuration, not of an executor. Pekko returns the same instance
/// for a shared dispatcher, but a new `PinnedDispatcher` on each lookup, and
/// the actors of a pinned dispatcher each run on an executor of their own.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct MessageDispatcher {
  id: String,
  throughput: Throughput,
}

impl MessageDispatcher {
  pub(crate) fn new(id: String, throughput: Throughput) -> Self {
    Self { id, throughput }
  }

  /// Returns the id of the dispatcher, after any alias.
  ///
  /// Mirrors `MessageDispatcher.id`.
  pub fn id(&self) -> &str {
    &self.id
  }

  /// Returns how many messages a mailbox of the dispatcher takes per run.
  ///
  /// Mirrors `MessageDispatcher.throughput`.
  pub fn throughput(&self) -> Throughput {
    self.throughput
  }
}
