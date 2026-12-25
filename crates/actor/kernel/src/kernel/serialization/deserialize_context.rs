// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The context that a reader of nested serialized values can pass on.

use crate::kernel::message::Message;

use super::{Serialization, SerializationError, SerializerId};

/// Provides access to the same serialization extension for nested payloads.
pub struct DeserializeContext<'a> {
  pub(super) serialization: &'a Serialization,
  pub(super) depth: u32,
}

impl DeserializeContext<'_> {
  /// Reads a nested payload with the serialization configuration of its enclosing value.
  ///
  /// # Errors
  ///
  /// The error of the reader, or `NotSerializable` when the payload lies deeper than
  /// [`Serialization::max_nesting_depth`] (`NestedDeserialization.scala:51-61`).
  pub fn deserialize_nested(
    &mut self,
    bytes: &[u8],
    id: SerializerId,
    manifest: &str,
  ) -> Result<Message, SerializationError> {
    self.serialization.deserialize_at(self.depth, bytes, id, manifest)
  }
}
