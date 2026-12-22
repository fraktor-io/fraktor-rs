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

//! Serialization of a byte vector without a manifest or payload transformation.

use alloc::{format, string::String, vec::Vec};

use crate::kernel::{bytes::ByteBuffer, message::Message};

use super::{
  ByteBufferSerializer, DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer,
  SerializerId,
};

/// The built-in serializer for `Vec<u8>`.
///
/// Its identifier comes from the `serialization-identifiers` entry named by
/// its class name, as for Pekko's `BaseSerializer`.
pub struct ByteArraySerializer {
  id: SerializerId,
}

impl ByteArraySerializer {
  pub(super) const NAME: &'static str = "org.apache.pekko.serialization.ByteArraySerializer";

  /// Creates the serializer with the given wire identifier.
  pub const fn new(id: SerializerId) -> Self {
    Self { id }
  }

  fn payload(message: &Message) -> Result<&Vec<u8>, SerializationError> {
    message.downcast_ref::<Vec<u8>>().ok_or_else(|| {
      let name =
        if message.downcast_ref::<String>().is_some() { "java.lang.String" } else { message.payload_type_name() };
      SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("{} only serializes byte arrays, not [{name}]", Self::NAME),
      )
    })
  }
}

impl Serializer for ByteArraySerializer {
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
    Self::payload(message).cloned()
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(bytes.to_vec()))
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for ByteArraySerializer {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    if super::NullSerializer::is_null_message(message) {
      return Ok(());
    }
    buffer.put_slice(Self::payload(message)?).map_err(SerializationError::from)
  }

  fn deserialize_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(buffer.take_remaining().to_vec()))
  }
}
