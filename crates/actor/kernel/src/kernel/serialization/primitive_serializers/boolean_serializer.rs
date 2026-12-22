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

//! Serialization of a boolean as one flag byte.

use alloc::{format, vec, vec::Vec};

use crate::kernel::{bytes::ByteBuffer, message::Message};

use super::super::{
  ByteBufferSerializer, DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer,
  SerializerId,
};

/// The built-in serializer for `bool`, written as the byte 1 or 0.
///
/// Reading any other flag byte fails, as Pekko's `BooleanSerializer` does.
pub(in super::super) struct BooleanSerializer {
  id: SerializerId,
}

impl BooleanSerializer {
  pub(in super::super) const NAME: &'static str = "org.apache.pekko.serialization.BooleanSerializer";
  // The key of this serializer in Pekko's `serialization-identifiers`.
  pub(in super::super) const IDENTIFIER_KEY: &'static str = "primitive-boolean";

  pub(in super::super) const fn new(id: SerializerId) -> Self {
    Self { id }
  }
  const FALSE_BYTE: u8 = 0;
  const TRUE_BYTE: u8 = 1;

  fn flag_byte(message: &Message) -> Result<u8, SerializationError> {
    match message.downcast_ref::<bool>() {
      | Some(true) => Ok(Self::TRUE_BYTE),
      | Some(false) => Ok(Self::FALSE_BYTE),
      | None => Err(SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("Non boolean flag: [{}]", message.payload_type_name()),
      )),
    }
  }

  fn flag(byte: u8) -> Result<Message, SerializationError> {
    match byte {
      | Self::TRUE_BYTE => Ok(Message::new(true)),
      | Self::FALSE_BYTE => Ok(Message::new(false)),
      // Pekko prints the flag as a signed JVM byte.
      | other => Err(SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("Non boolean flag byte: {}", i8::from_ne_bytes([other])),
      )),
    }
  }
}

impl Serializer for BooleanSerializer {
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
    Ok(vec![Self::flag_byte(message)?])
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let byte = bytes.first().ok_or_else(|| SerializationError::index_out_of_bounds(0, bytes.len()))?;
    Self::flag(*byte)
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for BooleanSerializer {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    buffer.put_u8(Self::flag_byte(message)?).map_err(SerializationError::from)
  }

  fn deserialize_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Self::flag(buffer.get_u8()?)
  }
}
