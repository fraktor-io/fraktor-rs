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

//! A message in its serialized form.

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel::kernel::serialization::SerializerId;

/// The bytes of a message with what is needed to read them.
///
/// Mirrors `WireFormats.SerializedMessage` (`WireFormats.proto:57-61`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerializedMessage {
  message: Vec<u8>,
  serializer_id: SerializerId,
  manifest: String,
}

impl SerializedMessage {
  /// Creates the serialized form that `serializer_id` wrote. An empty `manifest` stands for none.
  #[must_use]
  pub const fn new(message: Vec<u8>, serializer_id: SerializerId, manifest: String) -> Self {
    Self { message, serializer_id, manifest }
  }

  /// Returns the bytes of the message.
  #[must_use]
  pub fn message(&self) -> &[u8] {
    &self.message
  }

  /// Returns the identifier of the serializer that wrote the bytes.
  #[must_use]
  pub const fn serializer_id(&self) -> SerializerId {
    self.serializer_id
  }

  /// Returns the manifest, empty when the serializer has none.
  #[must_use]
  pub fn manifest(&self) -> &str {
    &self.manifest
  }
}
