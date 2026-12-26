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

//! Why [`ProtobufSerializer`](super::ProtobufSerializer) does not write or read a message.

use alloc::string::{String, ToString};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::serialization::{SerializationError, SerializationErrorKind, SerializerId};

use super::ProtobufSerializer;

/// A message that the serializer refuses, or that the functions of its type refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ProtobufSerializerError {
  /// The bytes come without a manifest (`ProtobufSerializer.scala:148-149`).
  NoManifest,
  /// The manifest names no known type (`Serialization.scala:232-235`).
  UnknownClass { manifest: String, identifier: SerializerId },
  /// The type is neither on the allow list nor bound to the serializer
  /// (`ProtobufSerializer.scala:168-177`).
  NotAllowed { class: String },
  /// The type is allowed, and has no parser in the registry.
  NoParser { class: String },
  /// The type has no writer in the registry.
  NoWriter { class: String },
  /// The parser of the type failed with `cause`.
  ParserFailed { class: String, cause: String },
  /// The writer of the type failed with `cause`.
  WriterFailed { class: String, cause: String },
}

impl ProtobufSerializerError {
  const fn kind(&self) -> SerializationErrorKind {
    match self {
      | Self::UnknownClass { .. } => SerializationErrorKind::NotSerializable,
      | Self::NoManifest | Self::NotAllowed { .. } | Self::NoParser { .. } | Self::NoWriter { .. } => {
        SerializationErrorKind::IllegalArgument
      },
      | Self::ParserFailed { .. } | Self::WriterFailed { .. } => SerializationErrorKind::Other,
    }
  }
}

impl fmt::Display for ProtobufSerializerError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoManifest => {
        formatter.write_str("Need a protobuf message class to be able to serialize bytes using protobuf")
      },
      | Self::UnknownClass { manifest, identifier } => {
        write!(formatter, "Cannot find manifest class [{manifest}] for serializer with id [{}].", identifier.value())
      },
      | Self::NotAllowed { class } => write!(
        formatter,
        "Can't deserialize object of type [{class}] in [{}]. Only classes that are on the allow list are allowed for \
         security reasons. Configure allowed classes with pekko.actor.serialization-bindings or \
         pekko.serialization.protobuf.allowed-classes",
        ProtobufSerializer::NAME
      ),
      | Self::NoParser { class } => write!(formatter, "No protobuf parser is registered for class [{class}]"),
      | Self::NoWriter { class } => write!(formatter, "No protobuf writer is registered for class [{class}]"),
      | Self::ParserFailed { class, cause } => write!(formatter, "The protobuf parser of [{class}] failed: {cause}"),
      | Self::WriterFailed { class, cause } => write!(formatter, "The protobuf writer of [{class}] failed: {cause}"),
    }
  }
}

impl Error for ProtobufSerializerError {}

impl From<ProtobufSerializerError> for SerializationError {
  fn from(error: ProtobufSerializerError) -> Self {
    Self::new(error.kind(), error.to_string())
  }
}
