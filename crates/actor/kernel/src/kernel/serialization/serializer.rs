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

//! The byte-array interface to a message serializer.

use alloc::vec::Vec;

use crate::kernel::message::Message;

use super::{
  AsyncSerializer, ByteBufferSerializer, DeserializeContext, SerializableType, SerializationError, SerializerId,
  SerializerWithStringManifest,
};

/// Converts messages to and from bytes, as Pekko's `Serializer` does.
pub trait Serializer: Send + Sync + 'static {
  /// Returns the identifier used to select this serializer when reading.
  fn identifier(&self) -> SerializerId;

  /// Returns the name used for diagnostics.
  fn class_name(&self) -> &str;

  /// Returns whether the writer must include manifest information.
  fn include_manifest(&self) -> bool;

  /// Serializes a message to a byte vector.
  ///
  /// # Errors
  ///
  /// Returns the [`SerializationError`] of a serializer that does not take or
  /// cannot write `message`.
  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError>;

  /// Deserializes bytes, given the optional type hint and the enclosing context.
  ///
  /// # Errors
  ///
  /// Returns the [`SerializationError`] of a serializer that cannot read a
  /// message from `bytes` with `manifest`.
  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError>;

  /// Returns the string-manifest interface when the serializer implements it.
  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    None
  }

  /// Returns the buffer interface when the serializer implements it.
  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    None
  }

  /// Returns the async interface when the serializer implements it.
  ///
  /// Mirrors the `AsyncSerializer` trait a Pekko serializer mixes in.
  fn as_async(&self) -> Option<&dyn AsyncSerializer> {
    None
  }
}
