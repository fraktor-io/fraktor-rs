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

use super::{ChunkedMessage, SharedList};

#[derive(Clone)]
pub(super) struct CollectedChunks {
  serialized: SharedList<ByteString>,
  /// The first collected chunk was the first message of its producer controller.
  first: bool,
}

impl CollectedChunks {
  pub(super) const fn none() -> Self {
    Self { serialized: SharedList::new(), first: false }
  }

  /// Adds `chunk`. `first` is the mark of its sequenced message, which counts for the first chunk
  /// only (`ConsumerControllerImpl.scala:547`).
  #[must_use]
  pub(super) fn with(mut self, chunk: &ChunkedMessage, first: bool) -> Self {
    if self.serialized.is_empty() {
      self.first = first;
    }
    self.serialized.push(chunk.serialized.clone());
    self
  }

  pub(super) const fn first(&self) -> bool {
    self.first
  }

  /// Puts the message together with the serializer that `last` names
  /// (`ConsumerControllerImpl.scala:535-549`).
  pub(super) fn assemble<T: Any>(
    &self,
    last: &ChunkedMessage,
    serialization: &Serialization,
  ) -> Result<T, SerializationError> {
    let parts = self.serialized.oldest_first();
    let mut bytes = Vec::with_capacity(parts.iter().map(|part| part.len()).sum());
    for part in parts {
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
