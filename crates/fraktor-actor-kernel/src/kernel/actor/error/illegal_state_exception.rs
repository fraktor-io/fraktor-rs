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

//! The error a parent raises when a child creation runs in a defunct state.

use alloc::string::String;
use core::any::Any;
use core::fmt;

/// The error for an operation that cannot run in the actor's state.
///
/// Mirrors `org.apache.pekko.actor.IllegalStateException`. Pekko throws it
/// from `Children.attachChild` when a parent that is terminating or
/// terminated is asked for a child; the port returns it from
/// `ActorContext::actor_of` so a caller can react to it without unwinding.
/// The state refusal is kept apart from the name checks
/// ([`InvalidActorNameException`](super::InvalidActorNameException)) and the
/// configuration checks
/// ([`ConfigurationException`](super::ConfigurationException)), as in Pekko.
use core::any::TypeId;
use core::error;
#[derive(Clone, PartialEq, Eq)]
pub struct IllegalStateException {
  cause: String,
}

impl IllegalStateException {
  /// Creates the error with `message`.
  pub fn new(message: String) -> Self {
    Self { cause: message }
  }

  /// Creates the error for a parent that is terminating or terminated.
  ///
  /// Mirrors the `IllegalStateException` that `Children.attachChild` throws
  /// when a defunct guardian is asked for a child.
  pub fn terminating() -> Self {
    Self { cause: String::from("cannot create children while terminating or terminated") }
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
    formatter.write_str(&self.cause)
  }
}

impl fmt::Debug for IllegalStateException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("IllegalStateException").field(&self.cause).finish()
  }
}

impl error::Error for IllegalStateException {}
