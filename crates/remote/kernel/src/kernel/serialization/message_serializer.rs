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

//! `MessageSerializer` (`MessageSerializer.scala:27-114`).

use alloc::{borrow::Cow, boxed::Box, format, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, supervision::FailureCause},
  bytes::{byte_iterator::ByteOrder, ByteBuffer},
  message::Message,
  serialization::{
    Serialization, SerializationError, SerializationErrorKind, SerializationExtension, Serializer, SerializerId,
    Serializers,
  },
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_remote_port::RemoteSerializerPort;

use super::{payload_support::PayloadSupport, SerializedMessage, SerializerFailure};
use crate::kernel::sync::LockCell;

/// Carries messages over the wire with the serializers of an actor system.
///
/// Mirrors `org.apache.pekko.remote.MessageSerializer`. As a [`RemoteSerializerPort`] it is what a
/// connection asks for the identifier, the manifest and the bytes of a message
/// (`serializeForArtery`) and for the message of received bytes (`deserializeForArtery`).
pub struct MessageSerializer {
  system: WeakActorSystem,
  maximum_payload: usize,
  // Pekko reads and writes in the pooled buffer of the envelope. A serializer with a buffer interface
  // needs a buffer of this kind, so the ones it has used wait here for the next message.
  buffers: LockCell<Vec<ByteBuffer>>,
}

impl MessageSerializer {
  /// Creates a serializer for the messages of `system`, with its buffers behind a spin lock.
  ///
  /// A serializer with a buffer interface can write at most `maximum_payload` bytes, as the envelope
  /// buffer of Pekko has the size of the largest frame.
  #[must_use]
  pub fn new(system: WeakActorSystem, maximum_payload: usize) -> Self {
    Self::with_lock(system, maximum_payload, SpinLockFactory.new_lock())
  }

  /// As [`Self::new`], behind `lock`. A transport with several threads passes a lock of its adaptor.
  #[must_use]
  pub fn with_lock(system: WeakActorSystem, maximum_payload: usize, lock: Box<dyn RawLock>) -> Self {
    Self { system, maximum_payload, buffers: LockCell::new(lock, Vec::new()) }
  }

  /// Turns `message` into its serialized form (`MessageSerializer.scala:55-79`).
  ///
  /// # Errors
  ///
  /// `NotSerializable` when no serializer is bound to the message, and otherwise an error that names
  /// the message and holds the text of the serializer's own error or panic.
  pub fn serialize(&self, message: &Message) -> Result<SerializedMessage, SerializationError> {
    let serializer = self.serialization()?.find_serializer_for(message)?;
    SerializerFailure::catching(|| PayloadSupport::new(&self.system).serialize(message)).map_err(|failure| {
      let cause = FailureCause::from_actor_error(failure.into_error());
      let error = cause.message().unwrap_or_else(|| cause.logged_name());
      SerializationError::new(
        SerializationErrorKind::Other,
        format!(
          "Failed to serialize remote message [{}] using serializer [{}]. {error}",
          message.payload_type_name(),
          serializer.class_name()
        ),
      )
    })
  }

  /// Turns the serialized form back into the message (`MessageSerializer.scala:40-47`).
  ///
  /// # Errors
  ///
  /// The error of the serialization extension or of the serializer that the identifier names.
  pub fn deserialize(&self, message: &SerializedMessage) -> Result<Message, SerializationError> {
    self.serialization()?.deserialize(message.message(), message.serializer_id(), message.manifest())
  }

  fn serialization(&self) -> Result<Arc<Serialization>, SerializationError> {
    self.system.extension(&SerializationExtension).map_err(|error| {
      SerializationError::new(
        SerializationErrorKind::IllegalState,
        format!("SerializationExtension unavailable: {error}"),
      )
    })
  }

  /// The buffer of an envelope holds little-endian numbers (`EnvelopeBufferPool.scala:46`).
  fn allocate(capacity: usize) -> ByteBuffer {
    ByteBuffer::allocate(capacity).with_order(ByteOrder::LittleEndian)
  }

  /// Runs `body` with an empty buffer that holds at least `capacity` bytes.
  fn with_buffer<R>(&self, capacity: usize, body: impl FnOnce(&mut ByteBuffer) -> R) -> R {
    if capacity > self.maximum_payload {
      return body(&mut Self::allocate(capacity));
    }
    let waiting = self.buffers.with(Vec::pop);
    let mut buffer = waiting.unwrap_or_else(|| Self::allocate(self.maximum_payload));
    buffer.clear();
    let result = body(&mut buffer);
    self.buffers.with(|buffers| buffers.push(buffer));
    result
  }

  fn read(&self, id: SerializerId, manifest: &str, bytes: &[u8]) -> Result<Message, SerializationError> {
    let serialization = self.serialization()?;
    let takes_buffer = |serializer: Arc<dyn Serializer>| serializer.as_byte_buffer().is_some();
    if !serialization.serializer_by_identity(id).is_some_and(takes_buffer) {
      return serialization.deserialize(bytes, id, manifest);
    }
    self.with_buffer(bytes.len(), |buffer| {
      buffer.put_slice(bytes)?;
      buffer.flip();
      serialization.deserialize_buffer(buffer, id, manifest)
    })
  }
}

impl RemoteSerializerPort<Message> for MessageSerializer {
  type Error = SerializationError;

  fn identifier(&self, message: &Message) -> Result<u32, SerializationError> {
    let serializer = self.serialization()?.find_serializer_for(message)?;
    Ok(serializer.identifier().value() as u32)
  }

  fn manifest<'a>(&'a self, message: &'a Message) -> Result<Cow<'a, str>, SerializationError> {
    let serialization = self.serialization()?;
    let serializer = serialization.find_serializer_for(message)?;
    Serializers::manifest_for(serializer.as_ref(), message, serialization.types())
  }

  fn serialize(&self, message: &Message, write: &mut dyn FnMut(&[u8])) -> Result<(), SerializationError> {
    let serializer = self.serialization()?.find_serializer_for(message)?;
    let Some(buffered) = serializer.as_byte_buffer() else {
      write(&serializer.to_binary(message)?);
      return Ok(());
    };
    self.with_buffer(0, |buffer| {
      buffered.to_binary_into(message, buffer)?;
      buffer.flip();
      write(buffer.take_remaining());
      Ok(())
    })
  }

  fn is_overflow(&self, error: &SerializationError) -> bool {
    error.kind() == SerializationErrorKind::BufferOverflow
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<Message, SerializationError> {
    self.read(SerializerId::new(serializer as i32), manifest, bytes)
  }
}
