// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One piece of a message that was serialized and split.

use alloc::{sync::Arc, vec::Vec};
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  bytes::byte_string::ByteString,
  message::Message,
  serialization::{Serialization, SerializationError, SerializationExtension, SerializerId, Serializers},
  sync::Arc as KernelArc,
};
use fraktor_actor_typed_domain::DeliveryChunk;

use crate::{adapter::typed::TypedActorContextOps, context::ActorContext};

/// A part of a serialized message (`ChunkedMessage.scala:25-40`).
///
/// The fields are open so that a durable queue can write a chunk to its storage and read it back.
#[derive(Clone, PartialEq)]
pub struct ChunkedMessage {
  /// The bytes of this part.
  pub serialized: ByteString,
  /// The message begins with this part.
  pub first_chunk: bool,
  /// The message ends with this part.
  pub last_chunk: bool,
  /// Identifier of the serializer that wrote the message.
  pub serializer_id: SerializerId,
  /// Type hint for the serializer.
  pub manifest: Arc<str>,
}

impl ChunkedMessage {
  /// Serializes `message` and splits it into chunks of `size` bytes
  /// (`ProducerControllerImpl.scala:351-374`).
  pub(super) fn create<T: Any + Send + Sync>(
    message: T,
    size: u32,
    serialization: &Serialization,
  ) -> Result<Vec<Self>, SerializationError> {
    let message = Message::new(message);
    let serializer = serialization.find_serializer_for(&message)?;
    let bytes = KernelArc::<[u8]>::from(serializer.to_binary(&message)?);
    let manifest = Arc::<str>::from(Serializers::manifest_for(serializer.as_ref(), &message, serialization.types())?);
    let size = usize::try_from(size).unwrap_or(usize::MAX);
    let mut chunks = Vec::new();
    let mut start = 0;
    loop {
      let chunk = DeliveryChunk::cut(bytes.len(), size, start);
      chunks.push(Self {
        serialized: ByteString::from_shared_range(KernelArc::clone(&bytes), chunk.start, chunk.end - chunk.start),
        first_chunk: chunk.first,
        last_chunk: chunk.last,
        serializer_id: serializer.identifier(),
        manifest: Arc::clone(&manifest),
      });
      if chunk.last {
        return Ok(chunks);
      }
      start = chunk.end;
    }
  }
}

impl fmt::Debug for ChunkedMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      formatter,
      "ChunkedMessage({},{},{},{},{})",
      self.serialized.len(),
      self.first_chunk,
      self.last_chunk,
      self.serializer_id.value(),
      self.manifest
    )
  }
}

/// The serialization extension of the system that runs the actor of `ctx`.
pub(super) fn serialization<M: 'static>(ctx: &mut dyn ActorContext<M>) -> Result<KernelArc<Serialization>, ActorError> {
  let extension = ctx.to_classic(|classic| classic.system().extension(&SerializationExtension));
  Ok(extension.ok_or_else(|| ActorError::message("Chunked messages need a kernel actor"))??)
}
