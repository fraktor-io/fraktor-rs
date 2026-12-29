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

use alloc::{format, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::actor_system::WeakActorSystem,
  message::Message,
  serialization::{
    DeserializeContext, Serialization, SerializationError, SerializationErrorKind, SerializationExtension, Serializer,
    SerializerId, Serializers,
  },
  sync::Arc,
};

use super::{throwable::ThrowableSupport, wire_fields::WireFields, SerializedMessage};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Writes and reads `ContainerFormats.Payload` (`WrappedPayloadSupport.scala:34-117`).
pub(super) struct PayloadSupport<'a> {
  system: &'a WeakActorSystem,
}

impl<'a> PayloadSupport<'a> {
  pub(super) const fn new(system: &'a WeakActorSystem) -> Self {
    Self { system }
  }

  pub(super) fn serialization(&self) -> Result<Arc<Serialization>, SerializationError> {
    self.system.extension(&SerializationExtension).map_err(|error| {
      SerializationError::new(
        SerializationErrorKind::IllegalState,
        format!("SerializationExtension unavailable: {error}"),
      )
    })
  }

  /// Serializes `message` with the serializer that is bound to it. A failure is never replaced here
  /// (`MessageSerializer.scala:55-79`, `MessageContainerSerializer.scala:43-53`,
  /// `DaemonMsgCreateSerializer.scala:260-290`).
  pub(super) fn serialize(&self, message: &Message) -> Result<SerializedMessage, SerializationError> {
    let serialization = self.serialization()?;
    let serializer = serialization.find_serializer_for(message)?;
    Self::write(&serialization, serializer.as_ref(), message)
  }

  fn write(
    serialization: &Serialization,
    serializer: &dyn Serializer,
    message: &Message,
  ) -> Result<SerializedMessage, SerializationError> {
    let bytes = serializer.to_binary(message)?;
    let manifest = Serializers::manifest_for(serializer, message, serialization.types())?;
    Ok(SerializedMessage::new(bytes, serializer.identifier(), manifest.into_owned()))
  }

  /// Writes the payload of `message`, or that of its replacement when it is a failure that only the disabled
  /// Java serializer takes (`WrappedPayloadSupport.scala:60-94`).
  ///
  /// # Errors
  ///
  /// The error of the lookup or of the serializer. A failure that no serializer is bound to is not replaced, and
  /// neither is one whose replacement has no serializer.
  pub(super) fn encode(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let serialization = self.serialization()?;
    let serializer = serialization.find_serializer_for(message)?;
    let is_refused = Serializers::is_disabled_java(serializer.as_ref());
    let replacement = is_refused.then(|| ThrowableSupport::new(self.system).replacement_of(message)).flatten();
    let serialized = match replacement {
      | Some(replacement) => self.serialize(&replacement)?,
      | None => Self::write(&serialization, serializer.as_ref(), message)?,
    };
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(serialized.message());
    writer.varint::<2>(i64::from(serialized.serializer_id().value()) as u64);
    if !serialized.manifest().is_empty() {
      writer.bytes::<4>(serialized.manifest().as_bytes());
    }
    Ok(writer.finish())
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

  /// Checks the fields that a payload must have, without reading what it encloses.
  pub(super) fn check(payload: &ControlPayload<'_>) -> Result<(), SerializationError> {
    let fields = WireFields::new("Payload", payload);
    fields.bytes(1, "enclosedMessage")?;
    fields.int(2, "serializerId").map(drop)
  }
}
