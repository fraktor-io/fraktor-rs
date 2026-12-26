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

use alloc::{format, sync::Arc, vec::Vec};
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  bytes::byte_string::ByteString,
  serialization::{Serialization, SerializationError, SerializationErrorKind},
};

use super::ChunkedMessage;

/// A list that ends with the latest chunk. Adding one to a clone costs the same for any number of
/// chunks, and every command clones the state of the controller.
#[derive(Clone, Default)]
pub(super) struct CollectedChunks {
  latest: Option<Arc<Collected>>,
  /// The first collected chunk was the first message of its producer controller.
  first: bool,
}

struct Collected {
  serialized: ByteString,
  previous: Option<Arc<Collected>>,
}

impl CollectedChunks {
  /// Adds `chunk`. `first` is the mark of its sequenced message, which counts for the first chunk
  /// only (`ConsumerControllerImpl.scala:547`).
  #[must_use]
  pub(super) fn with(self, chunk: &ChunkedMessage, first: bool) -> Self {
    let first = if self.latest.is_none() { first } else { self.first };
    Self { latest: Some(Arc::new(Collected { serialized: chunk.serialized.clone(), previous: self.latest })), first }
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
    let mut parts = Vec::new();
    let mut next = &self.latest;
    while let Some(collected) = next {
      parts.push(&collected.serialized);
      next = &collected.previous;
    }
    let mut bytes = Vec::with_capacity(parts.iter().map(|part| part.len()).sum());
    for part in parts.iter().rev() {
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

impl Drop for Collected {
  /// Frees the earlier chunks one after another. A nested drop would use stack for each chunk.
  fn drop(&mut self) {
    let mut next = self.previous.take();
    while let Some(collected) = next {
      next = Arc::into_inner(collected).and_then(|mut collected| collected.previous.take());
    }
  }
}
