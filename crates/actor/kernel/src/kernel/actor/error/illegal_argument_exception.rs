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

//! The error raised when a method receives an illegal or inappropriate argument.

use alloc::string::String;
use core::{
  any::{Any, TypeId},
  error, fmt,
};

/// The error for an illegal or inappropriate argument.
///
/// Mirrors `java.lang.IllegalArgumentException` as thrown by Pekko (for example
/// in `ConsumerControllerImpl.enforceLocalConsumer` and
/// `ProducerControllerImpl.enforceLocalProducer`), allowing typed supervision
/// strategies to match it by type.
#[derive(Clone, PartialEq, Eq)]
pub struct IllegalArgumentException {
  cause: String,
}

impl IllegalArgumentException {
  /// Creates the error with `message`.
  pub fn new(message: String) -> Self {
    Self { cause: message }
  }

  /// Returns the description of the failure.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.cause
  }

  /// Returns whether this error is an instance of `T`.
  ///
  /// Mirrors Pekko's `e match { case _: T => ... }`: a caller that holds a
  /// concrete error narrows it the same way it would narrow a caught
  /// exception.
  pub fn is<T: Any>(&self) -> bool {
    TypeId::of::<T>() == TypeId::of::<Self>()
  }
}

impl fmt::Display for IllegalArgumentException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.cause)
  }
}

impl fmt::Debug for IllegalArgumentException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("IllegalArgumentException").field(&self.cause).finish()
  }
}

impl error::Error for IllegalArgumentException {}
