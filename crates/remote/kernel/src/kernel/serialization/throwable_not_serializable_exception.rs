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

//! What stands for a failure whose own type cannot cross the wire.

use alloc::string::String;
use core::{error::Error, fmt};

/// Replaces a failure that no serializer takes.
///
/// Mirrors `org.apache.pekko.remote.serialization.ThrowableNotSerializableException`
/// (`ThrowableNotSerializableException.scala:22-29`). It keeps the text of the original failure and
/// the name of its type. The optional cause of the original never crosses the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThrowableNotSerializableException {
  original_message: String,
  original_class_name: String,
}

impl ThrowableNotSerializableException {
  /// Creates the replacement of a failure of type `original_class_name`.
  #[must_use]
  pub fn new(original_message: impl Into<String>, original_class_name: impl Into<String>) -> Self {
    Self { original_message: original_message.into(), original_class_name: original_class_name.into() }
  }

  /// Returns the text of the original failure, empty when it had none.
  #[must_use]
  pub fn original_message(&self) -> &str {
    &self.original_message
  }

  /// Returns the name of the type of the original failure.
  #[must_use]
  pub fn original_class_name(&self) -> &str {
    &self.original_class_name
  }
}

impl fmt::Display for ThrowableNotSerializableException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Serialization of [{}] failed. {}", self.original_class_name, self.original_message)
  }
}

impl Error for ThrowableNotSerializableException {}
