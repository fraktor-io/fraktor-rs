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

//! Where the state of an aggregate goes in each persistence mode.

use alloc::{string::String, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  message::Message,
  serialization::{Serialization, SerializerId, Serializers},
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel_domain::DurableStateRevision;
use fraktor_persistence_port::{durable_state::DurableStateRecord, registry::ErasedDurableStateStore};

use super::{ephemeral_states::EphemeralStates, store_failure::StoreFailure};

/// The store of one aggregate. Every mode answers through a future, so the aggregate takes the same
/// path in each.
#[derive(Clone)]
pub(super) enum StateStore {
  /// The configured store, which gets serialized states.
  Persisted {
    /// The store.
    store: Arc<dyn ErasedDurableStateStore>,
    /// The serializers of the actor system.
    serialization: KernelArc<Serialization>,
  },
  /// The memory of the actor system.
  Ephemeral(KernelArc<EphemeralStates>),
  /// Nothing.
  Deferred,
}

impl StateStore {
  /// Loads the state (`DurableStateStoreInteractions.scala:41-47`).
  pub(super) async fn get(self, persistence_id: String) -> Result<(Option<Message>, u64), ActorError> {
    match self {
      | Self::Persisted { store, serialization } => {
        let (record, revision) = store.get_object_erased(&persistence_id).await?;
        let decode = |record: DurableStateRecord| {
          serialization.deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)
        };
        Ok((record.map(decode).transpose()?, revision))
      },
      | Self::Ephemeral(states) => Ok(states.get(&persistence_id)),
      | Self::Deferred => Ok((None, 0)),
    }
  }

  /// Stores `value` at `revision` (`DurableStateStoreInteractions.scala:49-67`).
  pub(super) async fn upsert(
    self,
    persistence_id: String,
    revision: DurableStateRevision,
    value: Message,
    tag: String,
    timestamp_millis: u64,
  ) -> Result<(), StoreFailure> {
    match self {
      | Self::Persisted { store, serialization } => {
        let serializer = serialization.find_serializer_for(&value).map_err(ActorError::from)?;
        let payload = serializer.to_binary(&value).map_err(ActorError::from)?;
        let manifest =
          Serializers::manifest_for(serializer.as_ref(), &value, serialization.types()).map_err(ActorError::from)?;
        let record = DurableStateRecord {
          persistence_id,
          revision: revision.value(),
          payload,
          serializer_id: serializer.identifier().value(),
          manifest: manifest.into_owned(),
          tag,
          timestamp_millis,
        };
        Ok(store.upsert_object_erased(record).await?)
      },
      | Self::Ephemeral(states) => Ok(states.write(&persistence_id, revision, Some(value))?),
      | Self::Deferred => Ok(()),
    }
  }

  /// Deletes the state at `revision` (`DurableStateStoreInteractions.scala:69-85`).
  pub(super) async fn delete(self, persistence_id: String, revision: DurableStateRevision) -> Result<(), StoreFailure> {
    match self {
      | Self::Persisted { store, .. } => Ok(store.delete_object_erased(&persistence_id, Some(revision.value())).await?),
      | Self::Ephemeral(states) => Ok(states.write(&persistence_id, revision, None)?),
      | Self::Deferred => Ok(()),
    }
  }
}
