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

//! Why an identifier is refused, with the messages of Pekko (`PersistenceId.scala:61-69,159-160`,
//! `ReplicationId.scala:20,44-53`).

use alloc::string::String;
use core::{error::Error, fmt};

/// Why a [`PersistenceId`](super::PersistenceId) or a [`ReplicationId`](super::ReplicationId) is
/// refused. Pekko throws an `IllegalArgumentException` with the same text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersistenceIdError {
  /// The identifier has only characters up to U+0020, or none.
  Empty,
  /// The entity id contains the separator.
  EntityIdContainsSeparator {
    /// The refused entity id.
    entity_id: String,
    /// The separator.
    separator: String,
  },
  /// The entity type hint, or the type name of a replication id, contains the separator.
  EntityTypeHintContainsSeparator {
    /// The refused entity type hint.
    entity_type_hint: String,
    /// The separator.
    separator: String,
  },
  /// The replica id contains the separator.
  ReplicaIdContainsSeparator {
    /// The refused replica id.
    replica_id: String,
    /// The separator.
    separator: String,
  },
  /// The text does not have the three parts of a replication id.
  InvalidReplicationId {
    /// The refused text.
    id: String,
  },
}

impl fmt::Display for PersistenceIdError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let (part, value, separator) = match self {
      | Self::Empty => return f.write_str("persistenceId must not be empty"),
      | Self::InvalidReplicationId { id } => return write!(f, "requirement failed: invalid replication id {id}"),
      | Self::EntityIdContainsSeparator { entity_id, separator } => ("entityId", entity_id, separator),
      | Self::EntityTypeHintContainsSeparator { entity_type_hint, separator } => {
        ("entityTypeHint", entity_type_hint, separator)
      },
      | Self::ReplicaIdContainsSeparator { replica_id, separator } => ("replicaId", replica_id, separator),
    };
    write!(f, "{part} [{value}] contains [{separator}] which is a reserved character")
  }
}

impl Error for PersistenceIdError {}
