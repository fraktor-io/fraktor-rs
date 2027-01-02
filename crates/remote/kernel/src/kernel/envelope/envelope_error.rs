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

//! Why an envelope is rejected.

use core::{
  error::Error,
  fmt::{Display, Formatter, Result},
};

use fraktor_remote_domain::envelope_header::EnvelopeHeaderError;

/// A malformed envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvelopeError {
  /// The fixed header is short or from a newer protocol version.
  Header(EnvelopeHeaderError),
  /// The metadata container or a literal runs past the end of the buffer.
  TruncatedSection,
  /// A literal is longer than 32767 bytes to read, or not US-ASCII or longer than 65535 bytes to
  /// write (`EnvelopeBufferPool.scala:528-558`).
  InvalidLiteral,
  /// A control message names an unknown manifest or lacks a `required` field.
  InvalidControlPayload,
  /// The peer's compression table cannot resolve the sender or the recipient.
  UnknownActorRef,
  /// The peer's compression table cannot resolve the class manifest.
  UnknownManifest,
  /// The serializer rejected a user message or the message inside a system message envelope.
  InvalidUserPayload,
  /// The stage holds no undecoded buffer.
  NothingToDecode,
}

impl Display for EnvelopeError {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    f.write_str(match self {
      | Self::Header(EnvelopeHeaderError::TooShort) => "the fixed header is short",
      | Self::Header(EnvelopeHeaderError::UnsupportedVersion) => "the header is from a newer protocol version",
      | Self::TruncatedSection => "the envelope ends inside a section",
      | Self::InvalidLiteral => "a literal is too long or not US-ASCII",
      | Self::InvalidControlPayload => "the control message is unknown or lacks a field",
      | Self::UnknownActorRef => "no table has the compressed actor reference",
      | Self::UnknownManifest => "no table has the compressed manifest",
      | Self::InvalidUserPayload => "the serializer did not read the message",
      | Self::NothingToDecode => "there is no envelope to decode",
    })
  }
}

impl Error for EnvelopeError {}
