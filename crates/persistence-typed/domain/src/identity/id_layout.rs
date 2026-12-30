// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Where the parts of a written identifier are (`PersistenceId.scala:123-145`).

use super::text_scan::separator_index;

/// The parts of a written identifier, as the positions of the default separators that end them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IdLayout {
  /// No separator: the whole text is the entity id.
  Unique,
  /// The first separator ends the entity type hint, and everything after it is the entity id.
  Entity { separator: usize },
  /// Exactly two separators: type name, entity id and replica id (`ReplicationId.scala:24-26`).
  Replica { first: usize, second: usize },
  /// Exactly two separators with nothing after the second one. Pekko takes the text for a replication
  /// id and then refuses it, because `split` drops the empty replica id (`ReplicationId.scala:18-22`).
  EmptyReplica,
}

impl IdLayout {
  /// Finds the parts of `id`.
  pub(super) const fn of(id: &[u8]) -> Self {
    let first = separator_index(id, 0);
    if first == id.len() {
      return Self::Unique;
    }
    let second = separator_index(id, first + 1);
    if second == id.len() {
      return Self::Entity { separator: first };
    }
    if separator_index(id, second + 1) < id.len() {
      return Self::Entity { separator: first };
    }
    if second + 1 == id.len() {
      return Self::EmptyReplica;
    }
    Self::Replica { first, second }
  }
}
