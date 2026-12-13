// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The error a system raises when it refuses its name.

use alloc::string::{String, ToString};
use core::fmt;

/// The error raised when an actor system is created with a name that is not
/// made of word characters.
///
/// Mirrors the `IllegalArgumentException` the constructor of Pekko's
/// `ActorSystemImpl` throws (`ActorSystem.scala:837-840`) when the name does
/// not match `^[a-zA-Z0-9][a-zA-Z0-9-_]*$`: an ASCII letter or digit first,
/// then ASCII letters, digits, `-` and `_`. The message is the original's.
/// `ActorSystem::try_new` returns it; the other constructors panic with its
/// message, as the original throws.
use core::error;
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct InvalidActorSystemNameException {
  name: String,
}

impl InvalidActorSystemNameException {
  /// Accepts `name` when it matches the original's rule for system names,
  /// and returns the error that names it otherwise.
  pub(crate) fn check(name: &str) -> Result<(), Self> {
    let mut characters = name.chars();
    let valid = characters.next().is_some_and(|first| first.is_ascii_alphanumeric())
      && characters.all(|character| character.is_ascii_alphanumeric() || character == '-' || character == '_');
    if valid {
      Ok(())
    } else {
      Err(Self { name: name.to_string() })
    }
  }

  /// Returns the name that was refused.
  pub fn name(&self) -> &str {
    &self.name
  }
}

impl fmt::Display for InvalidActorSystemNameException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      formatter,
      "invalid ActorSystem name [{}], must contain only word characters (i.e. [a-zA-Z0-9] plus non-leading '-' or '_')",
      self.name
    )
  }
}

impl error::Error for InvalidActorSystemNameException {}
