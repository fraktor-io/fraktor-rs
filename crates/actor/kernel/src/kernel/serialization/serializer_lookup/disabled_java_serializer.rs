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

//! The serializer that stands where Pekko has its Java serializer.

use alloc::vec::Vec;

use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogMarker, LogPublisher},
  },
  bytes::ByteBuffer,
  message::Message,
  serialization::{
    ByteBufferSerializer, DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer,
    SerializerId,
  },
};

const OUTGOING: &str = "Outgoing message attempted to use Java Serialization even though \
                        `pekko.actor.allow-java-serialization = off` was set! Message type was: [{}]";
const INCOMING: &str = "Incoming message attempted to use Java Serialization even though \
                        `pekko.actor.allow-java-serialization = off` was set!";
const ILLEGAL_SERIALIZATION: &str = "Attempted to serialize message using Java serialization while \
                                     `pekko.actor.allow-java-serialization` was disabled. Check WARNING logs for more \
                                     details.";
const ILLEGAL_DESERIALIZATION: &str = "Attempted to deserialize message using Java serialization while \
                                       `pekko.actor.allow-java-serialization` was disabled. Check WARNING logs for \
                                       more details.";

/// Refuses every message with a warning marked SECURITY, as Pekko's `DisabledJavaSerializer` does.
///
/// It has the identifier of the Java serializer, so bytes that a peer wrote with that one are refused
/// here as well (`Serializer.scala:379-420`).
pub(in super::super) struct DisabledJavaSerializer {
  id: SerializerId,
  log: LogPublisher,
}

impl DisabledJavaSerializer {
  /// The class that a configuration names, and the key of its identifier.
  pub(in super::super) const JAVA_NAME: &'static str = "org.apache.pekko.serialization.JavaSerializer";
  const NAME: &'static str = "org.apache.pekko.serialization.DisabledJavaSerializer";

  pub(in super::super) fn new(system: &ActorSystem, id: SerializerId) -> Self {
    Self { id, log: LogPublisher::for_system(system, "DisabledJavaSerializer") }
  }

  /// Whether Pekko sees a `JavaSerializer` or a `DisabledJavaSerializer` in it.
  pub(in super::super) fn is_java(serializer: &dyn Serializer) -> bool {
    serializer.class_name() == Self::NAME
  }

  fn refuse_outgoing(&self, message: &Message) -> SerializationError {
    self.log.warning_with_marker(LogMarker::security(), OUTGOING, &[message.payload_type_name()]);
    SerializationError::new(SerializationErrorKind::JavaSerializationDisabled, ILLEGAL_SERIALIZATION)
  }

  fn refuse_incoming(&self) -> SerializationError {
    self.log.warning_with_marker::<&str>(LogMarker::security(), INCOMING, &[]);
    SerializationError::new(SerializationErrorKind::JavaSerializationDisabled, ILLEGAL_DESERIALIZATION)
  }
}

impl Serializer for DisabledJavaSerializer {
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
    Err(self.refuse_outgoing(message))
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(self.refuse_incoming())
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for DisabledJavaSerializer {
  fn to_binary_into(&self, message: &Message, _buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    Err(self.refuse_outgoing(message))
  }

  fn deserialize_binary_buffer(
    &self,
    _buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(self.refuse_incoming())
  }
}
