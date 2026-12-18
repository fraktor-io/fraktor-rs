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

//! Serialized durable state record exchanged across the durable state store port.

use alloc::{string::String, vec::Vec};

/// Serialized durable state object stored in or loaded from a [`crate::durable_state::DurableStateStorePort`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableStateRecord {
  /// Persistence identifier of the owning entity.
  pub persistence_id: String,
  /// Monotonically increasing 1-based optimistic CAS revision number.
  pub revision: u64,
  /// Serialized state payload bytes.
  pub payload: Vec<u8>,
  /// Serializer identifier used to encode `payload`.
  pub serializer_id: i32,
  /// Optional serializer manifest string.
  pub manifest: String,
  /// Optional tag used by read-side durable state change queries.
  pub tag: String,
  /// Write timestamp in milliseconds since the Unix epoch.
  pub timestamp_millis: u64,
}
