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

//! The chunks that a consumer controller has collected so far.

use alloc::{format, vec::Vec};
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  bytes::byte_string::ByteString,
  serialization::{Serialization, SerializationError, SerializationErrorKind},
};

use super::ChunkedMessage;

pub(super) struct CollectedChunks {
  serialized: Vec<ByteString>,
  /// The first collected chunk was the first message of its producer controller.
  first: bool,
}

impl CollectedChunks {
  pub(super) const fn none() -> Self {
    Self { serialized: Vec::new(), first: false }
  }

  /// Drops the chunks of the message before.
  pub(super) fn clear(&mut self) {
    *self = Self::none();
  }

  /// Adds `chunk`. `first` is the mark of its sequenced message, which counts for the first chunk
  /// only (`ConsumerControllerImpl.scala:547`).
  pub(super) fn push(&mut self, chunk: ChunkedMessage, first: bool) {
    if self.serialized.is_empty() {
      self.first = first;
    }
    self.serialized.push(chunk.serialized);
  }

  /// The mark of the message that a chunk with the mark `last` completes.
  pub(super) const fn first(&self, last: bool) -> bool {
    if self.serialized.is_empty() {
      last
    } else {
      self.first
    }
  }

  /// Puts the collected chunks and `last` together with the serializer that `last` names
  /// (`ConsumerControllerImpl.scala:535-549`). The collected chunks stay, because a failure must
  /// leave the state of the controller as it was.
  pub(super) fn assemble<T: Any>(
    &self,
    last: &ChunkedMessage,
    serialization: &Serialization,
  ) -> Result<T, SerializationError> {
    let parts = || self.serialized.iter().chain([&last.serialized]);
    let mut bytes = Vec::with_capacity(parts().map(ByteString::len).sum());
    for part in parts() {
      for slice in part.as_byte_slices() {
        bytes.extend_from_slice(slice);
      }
    }
    let message = serialization.deserialize(&bytes, last.serializer_id, &last.manifest)?;
    message.try_into_inner().map_err(|other| {
      SerializationError::new(
        SerializationErrorKind::ClassCast,
        format!("The chunks hold a message of type [{}]", other.payload_type_name()),
      )
    })
  }
}
