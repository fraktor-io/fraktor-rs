// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Identifier of one replica of an entity (`ReplicationId.scala`).

use alloc::{borrow::ToOwned, string::String};
use core::fmt;

use super::{
  id_layout::IdLayout, text_scan::contains_separator, written_replication::WrittenReplication, PersistenceId,
  PersistenceIdError, ReplicaId,
};

/// Identifies one replica of a replicated entity by type name, entity id and replica.
///
/// Its [`persistence_id`](Self::persistence_id) includes the replica, so the replicas of one entity
/// write different journals.
///
/// ```
/// use fraktor_persistence_typed_domain::identity::{ReplicaId, ReplicationId};
///
/// let id = ReplicationId::new("ShoppingCart", "cart-1", ReplicaId::new("DC-A"))?;
/// assert_eq!(id.persistence_id().id(), "ShoppingCart|cart-1|DC-A");
/// # Ok::<(), fraktor_persistence_typed_domain::identity::PersistenceIdError>(())
/// ```
#[derive(Debug, Clone)]
pub struct ReplicationId {
  type_name: String,
  entity_id: String,
  replica_id: ReplicaId,
}

impl ReplicationId {
  /// Constructs the identifier of `replica_id` of the entity `entity_id` (`ReplicationId.scala:42-53`).
  ///
  /// # Errors
  /// Returns an error when one of the parts contains `|`. The type name comes first, then the entity id.
  pub fn new(
    type_name: impl Into<String>,
    entity_id: impl Into<String>,
    replica_id: ReplicaId,
  ) -> Result<Self, PersistenceIdError> {
    let (type_name, entity_id) = (type_name.into(), entity_id.into());
    let separator = PersistenceId::DEFAULT_SEPARATOR;
    let reserved = |part: &str| contains_separator(part.as_bytes(), separator.as_bytes());
    let separator = separator.to_owned();
    if reserved(&type_name) {
      return Err(PersistenceIdError::EntityTypeHintContainsSeparator { entity_type_hint: type_name, separator });
    }
    if reserved(&entity_id) {
      return Err(PersistenceIdError::EntityIdContainsSeparator { entity_id, separator });
    }
    if reserved(replica_id.id()) {
      return Err(PersistenceIdError::ReplicaIdContainsSeparator { replica_id: replica_id.id().to_owned(), separator });
    }
    Ok(Self { type_name, entity_id, replica_id })
  }

  /// Reads the three parts of `id` (`ReplicationId.scala:18-22`). Separators at the end of `id` do not
  /// count.
  ///
  /// # Errors
  /// Returns [`PersistenceIdError::InvalidReplicationId`] when `id` does not split into three parts.
  pub fn from_string(id: &str) -> Result<Self, PersistenceIdError> {
    let Some(WrittenReplication { first, second, end }) = WrittenReplication::of(id.as_bytes()) else {
      return Err(PersistenceIdError::InvalidReplicationId { id: id.to_owned() });
    };
    Self::new(&id[..first], &id[first + 1..second], ReplicaId::new(&id[second + 1..end]))
  }

  /// Returns whether `id` has exactly two separators (`ReplicationId.scala:24-26`).
  /// [`from_string`](Self::from_string) still refuses such a text when nothing follows the second one.
  #[must_use]
  pub const fn is_replication_id(id: &str) -> bool {
    matches!(IdLayout::of(id.as_bytes()), IdLayout::Replica { .. } | IdLayout::EmptyReplica)
  }

  /// Returns the name of the entity type.
  #[must_use]
  pub fn type_name(&self) -> &str {
    &self.type_name
  }

  /// Returns the id of the entity, which its replicas share.
  #[must_use]
  pub fn entity_id(&self) -> &str {
    &self.entity_id
  }

  /// Returns the replica.
  #[must_use]
  pub const fn replica_id(&self) -> &ReplicaId {
    &self.replica_id
  }

  /// Returns the identifier under which this replica writes its journal (`ReplicationId.scala:55-57`).
  #[must_use]
  pub fn persistence_id(&self) -> PersistenceId {
    PersistenceId::of_replica(self)
  }

  /// Returns the identifier of another replica of the same entity (`ReplicationId.scala:61-63`).
  ///
  /// # Errors
  /// Returns an error when `new_replica` contains `|`.
  pub fn with_replica(&self, new_replica: ReplicaId) -> Result<Self, PersistenceIdError> {
    Self::new(self.type_name.clone(), self.entity_id.clone(), new_replica)
  }
}

impl fmt::Display for ReplicationId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "ReplicationId({}, {}, ReplicaId({}))", self.type_name, self.entity_id, self.replica_id.id())
  }
}
