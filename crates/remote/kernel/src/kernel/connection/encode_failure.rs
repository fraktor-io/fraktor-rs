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

//! Why the encoder wrote no frame for a message (Codecs.scala:176-210).

use core::error::Error;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, bytes::ByteBufferError};

use crate::kernel::{
  envelope::EnvelopeError,
  serialization::{catch_panic, SerializerFailure},
};

/// What failed. `E` is the error of the serializer.
pub(crate) enum EncodeFailure<E> {
  /// The lookup of the serializer, the manifest or the payload failed.
  Serializer(SerializerFailure<E>),
  Header(EnvelopeError),
  /// The frame would exceed its limit, Pekko's `BufferOverflowException`.
  Oversized,
}

impl<E> EncodeFailure<E> {
  pub(crate) const fn returned(error: E) -> Self {
    Self::Serializer(SerializerFailure::returned(error))
  }

  /// Runs `body`, which encodes one message. Its panic is a failure of that message alone.
  pub(crate) fn catching<R>(body: impl FnOnce() -> Result<R, Self>) -> Result<R, Self> {
    catch_panic(body).unwrap_or_else(|payload| Err(Self::Serializer(SerializerFailure::raised(payload))))
  }
}

impl<E: Error + Send + Sync + 'static> EncodeFailure<E> {
  /// The cause as Pekko catches it, with its type.
  pub(crate) fn into_error(self) -> ActorError {
    match self {
      | Self::Serializer(failure) => failure.into_error(),
      | Self::Header(error) => ActorError::from(error),
      | Self::Oversized => ActorError::from(ByteBufferError::Overflow),
    }
  }
}
