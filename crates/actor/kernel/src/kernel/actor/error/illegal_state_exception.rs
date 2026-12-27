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

//! The error for an operation that cannot run in the actor's state.

use alloc::string::String;
use core::any::Any;
use core::any::TypeId;
use core::error;
use core::fmt;

/// The error for an operation that cannot run in the actor's state.
///
/// Mirrors Pekko's `IllegalStateException`. A refused child is an
/// [`ActorSpawnError`](super::ActorSpawnError) instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IllegalStateException(String);

impl IllegalStateException {
  /// Creates the error with `message`.
  pub fn new(message: String) -> Self {
    Self(message)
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

impl fmt::Display for IllegalStateException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

impl error::Error for IllegalStateException {}
