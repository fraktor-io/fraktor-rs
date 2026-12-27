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

//! Persistent event envelope delegating payload serialization to `fraktor-actor-kernel`.

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  message::Message,
  serialization::{Serialization, SerializationError, SerializerId},
};
use fraktor_persistence_port::journal::JournalRecord;

/// In-memory envelope for a persistent event before serialization or after deserialization.
#[derive(Clone)]
pub struct PersistentRepr {
  /// Persistence identifier of the owning entity.
  pub persistence_id: String,
  /// 1-based sequence number assigned to this event.
  pub sequence_nr: u64,
  /// Writer instance UUID that produced this event.
  pub writer_uuid: String,
  /// Event timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
  /// Event adapter manifest string (`WriteEventAdapter::manifest` / `ReadEventAdapter::from_journal`).
  pub manifest: String,
  /// Read-side query tags associated with this event.
  pub tags: Vec<String>,
  /// Whether this event has been logically marked deleted.
  pub deleted: bool,
  /// Domain event payload carried as an actor [`Message`].
  pub payload: Message,
  /// The sender of the command that the event came from. A journal does not store it.
  pub sender: Option<ActorRef>,
}

impl PersistentRepr {
  /// Encodes this envelope into a [`JournalRecord`] using the actor system's [`Serialization`] registry.
  ///
  /// The serializer's own string manifest is recorded in [`JournalRecord::manifest`] for decoding,
  /// while the event-adapter manifest (`self.manifest`) is carried separately in
  /// [`JournalRecord::adapter_manifest`].
  ///
  /// # Errors
  ///
  /// Returns [`SerializationError`] if no serializer is bound for `self.payload` or binary
  /// encoding fails.
  pub fn to_journal_record(&self, serialization: &Serialization) -> Result<JournalRecord, SerializationError> {
    let serializer = serialization.find_serializer_for(&self.payload)?;
    let bytes = serializer.to_binary(&self.payload)?;
    let serializer_manifest = if let Some(string_manifest) = serializer.as_string_manifest() {
      string_manifest.manifest(&self.payload)
    } else {
      String::new()
    };
    Ok(JournalRecord {
      persistence_id: self.persistence_id.clone(),
      sequence_nr: self.sequence_nr,
      payload: bytes,
      serializer_id: serializer.identifier().value(),
      manifest: serializer_manifest,
      adapter_manifest: self.manifest.clone(),
      writer_uuid: self.writer_uuid.clone(),
      timestamp_millis: self.timestamp_millis,
      tags: self.tags.clone(),
      deleted: self.deleted,
    })
  }

  /// Decodes a [`JournalRecord`] back into a [`PersistentRepr`] using the [`Serialization`] registry.
  ///
  /// Decodes the payload using [`JournalRecord::manifest`] (the serializer manifest) and restores
  /// [`PersistentRepr::manifest`] from [`JournalRecord::adapter_manifest`].
  ///
  /// # Errors
  ///
  /// Returns [`SerializationError`] if the serializer id is unknown or deserialization fails.
  pub fn from_journal_record(
    record: &JournalRecord,
    serialization: &Serialization,
  ) -> Result<Self, SerializationError> {
    let payload =
      serialization.deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)?;
    Ok(Self {
      persistence_id: record.persistence_id.clone(),
      sequence_nr: record.sequence_nr,
      writer_uuid: record.writer_uuid.clone(),
      timestamp_millis: record.timestamp_millis,
      manifest: record.adapter_manifest.clone(),
      tags: record.tags.clone(),
      deleted: record.deleted,
      payload,
      sender: None,
    })
  }

  /// Decodes a [`JournalRecord`] as [`from_journal_record`](Self::from_journal_record) does, and moves
  /// its fields instead of copying them.
  pub(crate) fn from_owned_journal_record(
    record: JournalRecord,
    serialization: &Serialization,
  ) -> Result<Self, SerializationError> {
    let payload =
      serialization.deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)?;
    Ok(Self {
      persistence_id: record.persistence_id,
      sequence_nr: record.sequence_nr,
      writer_uuid: record.writer_uuid,
      timestamp_millis: record.timestamp_millis,
      manifest: record.adapter_manifest,
      tags: record.tags,
      deleted: record.deleted,
      payload,
      sender: None,
    })
  }
}
