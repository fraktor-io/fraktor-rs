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

//! The error a system with a provided guardian raises for a top-level actor
//! created from outside.

use alloc::format;
use alloc::string::String;
use core::any::Any;
use core::fmt;

/// The error for an operation the receiver does not support.
///
/// Mirrors the `java.lang.UnsupportedOperationException` that
/// `ActorSystemImpl.actorOf` throws when the system was created with a
/// guardian of its own (`ActorSystem.scala:944-967`): such a system's
/// top-level actors are the children its guardian creates, so creating one
/// from outside is refused.
use core::any::TypeId;
use core::error;
#[derive(Clone, PartialEq, Eq)]
pub struct UnsupportedOperationException {
  cause: String,
}

impl UnsupportedOperationException {
  /// Creates the error with `message`.
  pub fn new(message: String) -> Self {
    Self { cause: message }
  }

  /// Creates the error for a top-level actor created from outside a system
  /// with a provided guardian, with the message of `actorOf(props, name)`
  /// when a name is given and of `actorOf(props)` otherwise.
  pub fn outside_top_level(name: Option<&str>) -> Self {
    let cause = match name {
      | Some(name) => {
        format!("cannot create top-level actor [{name}] from the outside on ActorSystem with custom user guardian")
      },
      | None => String::from("cannot create top-level actor from the outside on ActorSystem with custom user guardian"),
    };
    Self { cause }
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

impl fmt::Display for UnsupportedOperationException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.cause)
  }
}

impl fmt::Debug for UnsupportedOperationException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("UnsupportedOperationException").field(&self.cause).finish()
  }
}

impl error::Error for UnsupportedOperationException {}
