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

//! Serialized event record exchanged across the journal port boundary.

use alloc::{string::String, sync::Arc, vec::Vec};

/// Serialized event record stored in or replayed from a [`crate::journal::JournalPort`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalRecord {
  /// Persistence identifier of the owning entity.
  pub persistence_id: Arc<str>,
  /// 1-based sequence number. Raw records from overlapping writers can share a number.
  pub sequence_nr: u64,
  /// Serialized event payload bytes.
  pub payload: Vec<u8>,
  /// Serializer identifier used to encode `payload`.
  pub serializer_id: i32,
  /// Optional serializer manifest string.
  pub manifest: Arc<str>,
  /// Optional event-adapter manifest string carried independently from `manifest`.
  pub adapter_manifest: Arc<str>,
  /// Identifier of the writer instance that produced this record.
  pub writer_uuid: Arc<str>,
  /// Event timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
  /// Read-side query tags associated with this event.
  pub tags: Vec<String>,
  /// Whether this record has been logically marked deleted.
  pub deleted: bool,
}
