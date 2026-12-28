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

//! The `java.util.Optional` that `MiscMessageSerializer.scala:114-119, 473-480` sends.

use fraktor_actor_kernel::kernel::{
  message::Message,
  serialization::{NullSerializer, SerializationError, SerializationErrorKind},
};

/// A `java.util.Optional` on the wire, which Pekko keeps apart from a `scala.Option`.
///
/// Scala's `Option[Any]` is an `Option<Message>`.
#[derive(Debug, Clone)]
pub struct JavaOptional {
  value: Option<Message>,
}

impl JavaOptional {
  /// Creates an optional without a value.
  #[must_use]
  pub const fn empty() -> Self {
    Self { value: None }
  }

  /// Creates an optional with `value`.
  ///
  /// # Errors
  ///
  /// Returns an error when `value` is the null message, for which `Optional.of` throws.
  pub fn of(value: Message) -> Result<Self, SerializationError> {
    if NullSerializer::is_null_message(&value) {
      return Err(SerializationError::new(SerializationErrorKind::IllegalArgument, "An Optional cannot hold null"));
    }
    Ok(Self { value: Some(value) })
  }

  /// The value, if there is one.
  #[must_use]
  pub const fn get(&self) -> Option<&Message> {
    self.value.as_ref()
  }
}
