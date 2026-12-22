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

//! Serialization of a string as its UTF-8 bytes.

use alloc::{string::String, vec::Vec};

use crate::kernel::{bytes::ByteBuffer, message::Message, text::decode_utf8};

use super::super::{
  ByteBufferSerializer, DeserializeContext, NullSerializer, SerializableType, SerializationError,
  SerializationErrorKind, Serializer, SerializerId,
};

/// The built-in serializer for `String`, written as its UTF-8 bytes.
///
/// Reading replaces malformed UTF-8 with U+FFFD instead of failing, as Java's
/// `new String(bytes, UTF_8)` in Pekko's `StringSerializer` does.
pub(in super::super) struct StringSerializer {
  id: SerializerId,
}

impl StringSerializer {
  pub(in super::super) const NAME: &'static str = "org.apache.pekko.serialization.StringSerializer";
  // The key of this serializer in Pekko's `serialization-identifiers`.
  pub(in super::super) const IDENTIFIER_KEY: &'static str = "primitive-string";

  pub(in super::super) const fn new(id: SerializerId) -> Self {
    Self { id }
  }

  fn payload(message: &Message) -> Result<&String, SerializationError> {
    if NullSerializer::is_null_message(message) {
      return Err(SerializationError::new(SerializationErrorKind::NullPointer, "a null message is not a string"));
    }
    message.downcast_ref::<String>().ok_or_else(|| SerializationError::class_cast(message, "java.lang.String"))
  }

  fn decode(bytes: &[u8]) -> Message {
    Message::new(decode_utf8(bytes))
  }
}

impl Serializer for StringSerializer {
  fn identifier(&self) -> SerializerId {
    self.id
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Self::payload(message)?.as_bytes().to_vec())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Self::decode(bytes))
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for StringSerializer {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    buffer.put_slice(Self::payload(message)?.as_bytes()).map_err(SerializationError::from)
  }

  fn deserialize_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Self::decode(buffer.take_remaining()))
  }
}
