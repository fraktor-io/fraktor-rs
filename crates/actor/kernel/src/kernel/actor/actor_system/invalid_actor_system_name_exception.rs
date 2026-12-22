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

use alloc::string::String;
use core::{error, fmt};

#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
fn is_ascii_alnum_byte(byte: u8) -> bool {
  if byte >= b'a' && byte <= b'z' {
    return true;
  }
  if byte >= b'A' && byte <= b'Z' {
    return true;
  }
  byte >= b'0' && byte <= b'9'
}

fn is_inner_name_byte(byte: u8) -> bool {
  is_ascii_alnum_byte(byte) || byte == b'-' || byte == b'_'
}

fn is_valid_name_bytes(bytes: &[u8]) -> bool {
  if bytes.is_empty() {
    return false;
  }
  if !is_ascii_alnum_byte(bytes[0]) {
    return false;
  }
  let mut index = 1;
  while index < bytes.len() {
    if !is_inner_name_byte(bytes[index]) {
      return false;
    }
    index += 1;
  }
  true
}

/// The error raised when an actor system is created with a name that is not
/// made of word characters.
///
/// Mirrors the `IllegalArgumentException` the constructor of Pekko's
/// `ActorSystemImpl` throws (`ActorSystem.scala:837-840`) when the name does
/// not match `^[a-zA-Z0-9][a-zA-Z0-9-_]*$`: an ASCII letter or digit first,
/// then ASCII letters, digits, `-` and `_`. The message is the original's.
/// `ActorSystem::try_new` returns it; the other constructors panic with its
/// message, as the original throws.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct InvalidActorSystemNameException {
  name: String,
}

impl InvalidActorSystemNameException {
  /// Accepts `name` when it matches the original's rule for system names,
  /// and returns the error that names it otherwise.
  pub(crate) fn check(name: &str) -> Result<(), Self> {
    if is_valid_name_bytes(name.as_bytes()) {
      Ok(())
    } else {
      Err(Self { name: String::from(name) })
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
