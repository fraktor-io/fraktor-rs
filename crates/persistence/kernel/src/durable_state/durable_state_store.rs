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

//! A durable state store that takes and returns objects.

use alloc::{boxed::Box, string::String};

use fraktor_actor_kernel::kernel::{
  actor::extension::Extension,
  drop_one_by_one::DropOneByOne,
  message::Message,
  serialization::{Serialization, SerializerId, Serializers},
  sync::Arc,
  UserValue,
};
use fraktor_persistence_domain::DurableStateRevision;
use fraktor_persistence_port::{durable_state::DurableStateRecord, registry::ErasedDurableStateStore};

use super::DurableStateObjectError;

/// A store plugin together with the serializers of its actor system
/// (`DurableStateStore.scala:29-33`, `DurableStateUpdateStore.scala:25-65`).
///
/// A plugin of Pekko serializes the objects itself. A plugin here only sees
/// [`DurableStateRecord`]s, and this handle, which the
/// [`DurableStateStoreRegistry`](crate::extension::DurableStateStoreRegistry) returns, converts them.
pub struct DurableStateStore {
  /// The drop of a store of the user may panic, and an actor system drops all of its stores together.
  plugin: UserValue<Box<dyn ErasedDurableStateStore>>,
  serialization: Arc<Serialization>,
}

impl Extension for DurableStateStore {}

impl DurableStateStore {
  pub(crate) const fn new(plugin: Box<dyn ErasedDurableStateStore>, serialization: Arc<Serialization>) -> Self {
    Self { plugin: UserValue::new(plugin), serialization }
  }

  /// Returns the object of `persistence_id` and its revision, or no object after a deletion and before
  /// the first write, which has revision `0`.
  ///
  /// # Errors
  ///
  /// Fails when the plugin does, or when no serializer reads the stored bytes.
  pub async fn get_object(&self, persistence_id: &str) -> Result<(Option<Message>, u64), DurableStateObjectError> {
    let (record, revision) = self.plugin.get_object_erased(persistence_id).await?;
    let read = |record: DurableStateRecord| {
      self.serialization.deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)
    };
    Ok((record.map(read).transpose()?, revision))
  }

  /// Stores `value` at `revision`, which has to be the stored revision plus one.
  ///
  /// `tag` serves the queries of changes, and `timestamp_millis` counts from the Unix epoch.
  ///
  /// # Errors
  ///
  /// Fails when the plugin does, such as after another writer took the revision, or when `value` has no
  /// serializer. The plugin sees nothing of such a value.
  pub async fn upsert_object(
    &self,
    persistence_id: String,
    revision: DurableStateRevision,
    value: Message,
    tag: String,
    timestamp_millis: u64,
  ) -> Result<(), DurableStateObjectError> {
    let record = self.record_of(persistence_id, revision, value, tag, timestamp_millis)?;
    Ok(self.plugin.upsert_object_erased(record).await?)
  }

  /// Deletes the object at `revision`, which has to be the stored revision plus one.
  ///
  /// # Errors
  ///
  /// Fails when the plugin does.
  pub async fn delete_object(
    &self,
    persistence_id: &str,
    revision: DurableStateRevision,
  ) -> Result<(), DurableStateObjectError> {
    Ok(self.plugin.delete_object_erased(persistence_id, Some(revision.value())).await?)
  }

  /// Serializes `value` and drops it. The caller waits for the result of the write, and no panic of this
  /// drop takes its place.
  fn record_of(
    &self,
    persistence_id: String,
    revision: DurableStateRevision,
    value: Message,
    tag: String,
    timestamp_millis: u64,
  ) -> Result<DurableStateRecord, DurableStateObjectError> {
    let held = DropOneByOne(Some(value));
    let value = held.as_ref().expect("nobody takes the value out");
    let serializer = self.serialization.find_serializer_for(value)?;
    let manifest = Serializers::manifest_for(serializer.as_ref(), value, self.serialization.types())?;
    Ok(DurableStateRecord {
      persistence_id,
      revision: revision.value(),
      payload: serializer.to_binary(value)?,
      serializer_id: serializer.identifier().value(),
      manifest: manifest.into_owned(),
      tag,
      timestamp_millis,
    })
  }
}
