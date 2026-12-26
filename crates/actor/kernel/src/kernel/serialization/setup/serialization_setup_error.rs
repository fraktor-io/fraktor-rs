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

//! The failure of creating the serialization extension.

use alloc::string::{String, ToString};
use core::{error::Error, fmt};

use crate::kernel::{actor::extension::ExtensionError, serialization::SerializerId};

/// Why the serializers and bindings of an actor system were refused at
/// startup. The extension registry keeps it as an [`ExtensionError`] whose
/// cause name is `SerializationSetupError`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SerializationSetupError {
  /// A binding names a serializer alias that is not configured
  /// (`Serialization.scala:451,466`).
  UnknownAlias(String),
  /// A direct binding is for a type that is not registered under its name.
  /// Pekko binds the `Class` itself (`Serialization.scala:468-470`).
  UnregisteredType(String),
  /// Two serializers have the same identifier (`Serialization.scala:540-543`).
  DuplicateIdentifier {
    /// The identifier that both serializers have.
    id: SerializerId,
    /// The class name of the refused serializer.
    refused: String,
    /// The class name of the serializer that has the identifier.
    owner: String,
  },
  /// A serializer factory asked for the extension that is being created
  /// (`ActorSystem.scala:1213-1216`).
  AccessDuringCreation,
}

impl fmt::Display for SerializationSetupError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::UnknownAlias(alias) => write!(f, "No serializer with alias [{alias}]"),
      | Self::UnregisteredType(name) => write!(
        f,
        "No matching registered type for direct binding [{name}]. Register it in SerializerFactoryContext::types."
      ),
      | Self::DuplicateIdentifier { id, refused, owner } => {
        write!(f, "Serializer identifier [{}] of [{refused}] is not unique. It is also used by [{owner}].", id.value())
      },
      | Self::AccessDuringCreation => {
        f.write_str("A serializer must not access the SerializationExtension from its constructor. Use lazy init.")
      },
    }
  }
}

impl Error for SerializationSetupError {}

impl From<SerializationSetupError> for ExtensionError {
  fn from(error: SerializationSetupError) -> Self {
    Self::new("SerializationSetupError", error.to_string())
  }
}
