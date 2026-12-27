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

use core::fmt::{Debug, Display, Formatter, Result};

use alloc::{format, string::String};

use crate::kernel::envelope::EnvelopeError;

/// The step that failed. `E` is what the serializer reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EncodeFailure<E> {
  Serializer(E),
  Manifest(E),
  Header(EnvelopeError),
  Payload(E),
  /// The frame would exceed its limit, Pekko's `BufferOverflowException`.
  Oversized,
}

impl<E: Debug> EncodeFailure<E> {
  /// This failure with the text of the serializer's error, which need not be `Send`.
  pub(crate) fn into_text(self) -> EncodeFailure<String> {
    match self {
      | Self::Serializer(error) => EncodeFailure::Serializer(format!("{error:?}")),
      | Self::Manifest(error) => EncodeFailure::Manifest(format!("{error:?}")),
      | Self::Header(error) => EncodeFailure::Header(error),
      | Self::Payload(error) => EncodeFailure::Payload(format!("{error:?}")),
      | Self::Oversized => EncodeFailure::Oversized,
    }
  }
}

impl Display for EncodeFailure<String> {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    match self {
      | Self::Serializer(error) => write!(f, "no serializer took the message: {error}"),
      | Self::Manifest(error) => write!(f, "the serializer gave no manifest: {error}"),
      | Self::Header(error) => write!(f, "the envelope header was not written: {error:?}"),
      | Self::Payload(error) => write!(f, "the serializer did not write the message: {error}"),
      | Self::Oversized => f.write_str("the frame exceeds its limit"),
    }
  }
}
