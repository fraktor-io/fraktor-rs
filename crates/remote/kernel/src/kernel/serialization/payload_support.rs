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

//! Encloses a message of any type in a message of the remote serializers.

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::error::Error;

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, error::ActorInitializationException, supervision::ActorError},
  message::Message,
  serialization::{
    DeserializeContext, SerializationError, SerializationErrorKind, SerializationExtension, SerializerId, Serializers,
  },
};

use super::{wire_fields::WireFields, SerializedMessage, ThrowableNotSerializableException};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Writes and reads `ContainerFormats.Payload` (`WrappedPayloadSupport.scala:34-117`).
pub(super) struct PayloadSupport<'a> {
  system: &'a WeakActorSystem,
}

impl<'a> PayloadSupport<'a> {
  pub(super) const fn new(system: &'a WeakActorSystem) -> Self {
    Self { system }
  }

  /// Serializes `message` with the serializer that is bound to it.
  pub(super) fn serialize(&self, message: &Message) -> Result<SerializedMessage, SerializationError> {
    let serialization = self.system.extension(&SerializationExtension).map_err(|error| {
      SerializationError::new(
        SerializationErrorKind::IllegalState,
        format!("SerializationExtension unavailable: {error}"),
      )
    })?;
    let serializer = serialization.find_serializer_for(message)?;
    let bytes = serializer.to_binary(message)?;
    let manifest = Serializers::manifest_for(serializer.as_ref(), message, serialization.types())?;
    Ok(SerializedMessage::new(bytes, serializer.identifier(), manifest))
  }

  pub(super) fn encode(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let serialized = self.serialize(message)?;
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(serialized.message());
    writer.varint::<2>(i64::from(serialized.serializer_id().value()) as u64);
    if !serialized.manifest().is_empty() {
      writer.bytes::<4>(serialized.manifest().as_bytes());
    }
    Ok(writer.finish())
  }

  /// Writes a failure whose type is named `class_name`.
  ///
  /// A failure without a serializer crosses the wire as a [`ThrowableNotSerializableException`]
  /// (`WrappedPayloadSupport.scala:60-85`).
  pub(super) fn encode_error(
    &self,
    error: &(dyn Error + 'static),
    class_name: &str,
  ) -> Result<Vec<u8>, SerializationError> {
    self.encode(&Self::known_exception(error).unwrap_or_else(|| Self::replacement(error.to_string(), class_name)))
  }

  /// Returns the message for a failure of which only the text and the name of the type are known.
  pub(super) fn replacement(text: impl Into<String>, class_name: &str) -> Message {
    Message::new(ThrowableNotSerializableException::new(text, class_name))
  }

  fn known_exception(error: &(dyn Error + 'static)) -> Option<Message> {
    if let Some(exception) = error.downcast_ref::<ThrowableNotSerializableException>() {
      return Some(Message::new(exception.clone()));
    }
    error.downcast_ref::<ActorInitializationException>().map(|exception| Message::new(exception.clone()))
  }

  /// Reads the enclosed message with the serializer that its identifier names.
  pub(super) fn decode(
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let fields = WireFields::new("Payload", payload);
    let enclosed = fields.bytes(1, "enclosedMessage")?;
    let id = SerializerId::new(fields.int(2, "serializerId")?);
    let manifest = fields.optional_text(4)?.unwrap_or_default();
    cx.deserialize_nested(enclosed, id, &manifest)
  }

  /// Reads an enclosed failure.
  pub(super) fn decode_error(
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<ActorError, SerializationError> {
    let message = Self::decode(payload, cx)?;
    if let Some(exception) = message.downcast_ref::<ThrowableNotSerializableException>() {
      return Ok(ActorError::custom(exception.clone()));
    }
    if let Some(exception) = message.downcast_ref::<ActorInitializationException>() {
      return Ok(ActorError::custom(exception.clone()));
    }
    Err(SerializationError::new(
      SerializationErrorKind::ClassCast,
      format!("class [{}] cannot be cast to class [java.lang.Throwable]", message.payload_type_name()),
    ))
  }
}
