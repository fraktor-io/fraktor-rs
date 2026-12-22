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

//! Tagged change emitted on an accepted durable-state upsert or deletion.

use alloc::{string::String, vec::Vec};

use fraktor_persistence_port::durable_state::DurableStateRecord;

/// Tagged durable-state change produced when a revision write is accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableStateChange {
  /// Persistence identifier of the entity whose durable state changed.
  pub persistence_id: String,
  /// Accepted 1-based revision number for this change.
  pub revision: u64,
  /// Serialized state payload for an upsert, or `None` for a deletion.
  pub payload: Option<Vec<u8>>,
  /// Serializer identifier used to encode `payload` (0 for deletions).
  pub serializer_id: i32,
  /// Optional serializer manifest string.
  pub manifest: String,
  /// Tag associated with this change for read-side queries.
  pub tag: String,
  /// Change timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
}

impl DurableStateChange {
  pub(crate) fn from_upsert(record: &DurableStateRecord) -> Self {
    Self {
      persistence_id: record.persistence_id.clone(),
      revision: record.revision,
      payload: Some(record.payload.clone()),
      serializer_id: record.serializer_id,
      manifest: record.manifest.clone(),
      tag: record.tag.clone(),
      timestamp_millis: record.timestamp_millis,
    }
  }

  pub(crate) fn for_delete(persistence_id: String, revision: u64, tag: String, timestamp_millis: u64) -> Self {
    Self { persistence_id, revision, payload: None, serializer_id: 0, manifest: String::new(), tag, timestamp_millis }
  }
}
