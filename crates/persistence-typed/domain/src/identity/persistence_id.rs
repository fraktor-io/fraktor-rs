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

//! Identifier of a persistent actor (`PersistenceId.scala`).

use alloc::{borrow::ToOwned, string::String};
use core::fmt;

use super::{id_layout::IdLayout, id_refusal::IdRefusal, text_scan::is_blank, PersistenceIdError, ReplicationId};

/// Unique identifier of a persistent actor in the journal and the snapshot store.
///
/// ```
/// use fraktor_persistence_typed_domain::identity::PersistenceId;
///
/// let id = PersistenceId::of("ShoppingCart", "cart-1")?;
/// assert_eq!(id.id(), "ShoppingCart|cart-1");
/// assert_eq!(id.entity_type_hint()?, "ShoppingCart");
/// # Ok::<(), fraktor_persistence_typed_domain::identity::PersistenceIdError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PersistenceId {
  id: String,
}

impl PersistenceId {
  /// Separator that joins an entity type hint and an entity id by default (`PersistenceId.scala:25`).
  pub const DEFAULT_SEPARATOR: &'static str = "|";

  /// Joins `entity_type_hint` and `entity_id` with [`DEFAULT_SEPARATOR`](Self::DEFAULT_SEPARATOR)
  /// (`PersistenceId.scala:40-41,90-91`).
  ///
  /// Cluster Sharding is often used with event-sourced entities, and this is the usual format for them.
  /// It is a convenience: [`of_unique_id`](Self::of_unique_id) takes any other one.
  ///
  /// # Errors
  /// Returns an error when the entity id or the entity type hint contains the separator.
  pub fn of(entity_type_hint: &str, entity_id: &str) -> Result<Self, PersistenceIdError> {
    Self::of_with_separator(entity_type_hint, entity_id, Self::DEFAULT_SEPARATOR)
  }

  /// Joins `entity_type_hint` and `entity_id` with `separator` (`PersistenceId.scala:60-72,110-111`).
  /// The separator may be empty.
  ///
  /// # Errors
  /// Returns an error when the entity id or the entity type hint contains a separator that is not empty,
  /// or when the joined identifier has only characters up to U+0020.
  pub fn of_with_separator(
    entity_type_hint: &str,
    entity_id: &str,
    separator: &str,
  ) -> Result<Self, PersistenceIdError> {
    let refusal = IdRefusal::of(entity_type_hint.as_bytes(), entity_id.as_bytes(), separator.as_bytes());
    match refusal {
      | None => Ok(Self { id: [entity_type_hint, separator, entity_id].concat() }),
      | Some(IdRefusal::EntityId) => Err(PersistenceIdError::EntityIdContainsSeparator {
        entity_id: entity_id.to_owned(),
        separator: separator.to_owned(),
      }),
      | Some(IdRefusal::EntityTypeHint) => Err(PersistenceIdError::EntityTypeHintContainsSeparator {
        entity_type_hint: entity_type_hint.to_owned(),
        separator: separator.to_owned(),
      }),
      | Some(IdRefusal::Blank) => Err(PersistenceIdError::Empty),
    }
  }

  /// Takes `id` as the full unique identifier (`PersistenceId.scala:116-117`).
  ///
  /// # Errors
  /// Returns [`PersistenceIdError::Empty`] when `id` has only characters up to U+0020, which are the
  /// ones that `String.trim` removes (`PersistenceId.scala:159-160`).
  pub fn of_unique_id(id: impl Into<String>) -> Result<Self, PersistenceIdError> {
    let id = id.into();
    if is_blank(id.as_bytes()) {
      return Err(PersistenceIdError::Empty);
    }
    Ok(Self { id })
  }

  /// Joins the parts of a replication id. The two separators keep it from being blank.
  pub(super) fn of_replica(replica: &ReplicationId) -> Self {
    let parts = [replica.type_name(), replica.entity_id(), replica.replica_id().id()];
    Self { id: parts.join(Self::DEFAULT_SEPARATOR) }
  }

  /// Extracts the entity type hint from `id`, which is empty when `id` has no default separator
  /// (`PersistenceId.scala:123-131`).
  ///
  /// # Errors
  /// Returns [`PersistenceIdError::InvalidReplicationId`] when `id` has exactly two separators and ends
  /// with the second one. Pekko takes such a text for a replication id and refuses it.
  pub fn extract_entity_type(id: &str) -> Result<&str, PersistenceIdError> {
    match IdLayout::of(id.as_bytes()) {
      | IdLayout::Unique => Ok(""),
      | IdLayout::Entity { separator } => Ok(&id[..separator]),
      | IdLayout::Replica { first, .. } => Ok(&id[..first]),
      | IdLayout::EmptyReplica => Err(PersistenceIdError::InvalidReplicationId { id: id.to_owned() }),
    }
  }

  /// Extracts the entity id from `id`, which is all of `id` when it has no default separator
  /// (`PersistenceId.scala:137-145`).
  ///
  /// # Errors
  /// Fails as [`extract_entity_type`](Self::extract_entity_type) does.
  pub fn extract_entity_id(id: &str) -> Result<&str, PersistenceIdError> {
    match IdLayout::of(id.as_bytes()) {
      | IdLayout::Unique => Ok(id),
      | IdLayout::Entity { separator } => Ok(&id[separator + 1..]),
      | IdLayout::Replica { first, second } => Ok(&id[first + 1..second]),
      | IdLayout::EmptyReplica => Err(PersistenceIdError::InvalidReplicationId { id: id.to_owned() }),
    }
  }

  /// Returns the full unique identifier.
  #[must_use]
  pub fn id(&self) -> &str {
    &self.id
  }

  /// Returns the entity type hint of this identifier.
  ///
  /// # Errors
  /// Fails as [`extract_entity_type`](Self::extract_entity_type) does.
  pub fn entity_type_hint(&self) -> Result<&str, PersistenceIdError> {
    Self::extract_entity_type(&self.id)
  }

  /// Returns the entity id of this identifier.
  ///
  /// # Errors
  /// Fails as [`extract_entity_type`](Self::extract_entity_type) does.
  pub fn entity_id(&self) -> Result<&str, PersistenceIdError> {
    Self::extract_entity_id(&self.id)
  }

  /// Returns the entity type hint and the entity id together (`PersistenceId.scala:147-148`).
  ///
  /// # Errors
  /// Fails as [`extract_entity_type`](Self::extract_entity_type) does.
  pub fn parts(&self) -> Result<(&str, &str), PersistenceIdError> {
    Ok((self.entity_type_hint()?, self.entity_id()?))
  }
}

impl fmt::Display for PersistenceId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "PersistenceId({})", self.id)
  }
}

impl From<PersistenceId> for String {
  fn from(value: PersistenceId) -> Self {
    value.id
  }
}
