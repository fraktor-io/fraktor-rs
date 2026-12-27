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

//! The failure of a selection element that names no actor path.

use alloc::string::String;
use core::error::Error;
use core::fmt;

/// The error for an element of an [`ActorSelection`](super::ActorSelection)
/// that cannot be read as the name of a child.
///
/// An element may come from another system, and it is read only when the
/// selection is delivered. The actor that delivers a selection it received
/// fails with this error, and its supervisor decides, as with the exceptions
/// that Pekko throws out of `ActorCell.receiveSelection`
/// (`ActorCell.scala:603-607`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InvalidSelectionElementError {
  /// The text after `#` is not a signed 32-bit number.
  ///
  /// Mirrors the `NumberFormatException` of `ActorCell.splitNameAndUid`
  /// (`ActorCell.scala:399-403`). Holds the whole element.
  InvalidUid(String),
  /// The name holds the path separator `/`.
  ///
  /// Mirrors the `IllegalArgumentException` of `ChildActorPath`
  /// (`ActorPath.scala:359-360`). Holds the name without its uid.
  PathSeparator(String),
}

impl InvalidSelectionElementError {
  /// Says what is wrong with the element without quoting its text.
  pub(super) const fn reason(&self) -> &'static str {
    match self {
      | Self::InvalidUid(_) => "invalid uid after # in selection element",
      | Self::PathSeparator(_) => "/ is a path separator and is not legal in ActorPath names",
    }
  }
}

impl fmt::Display for InvalidSelectionElementError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let (Self::InvalidUid(text) | Self::PathSeparator(text)) = self;
    write!(formatter, "{}: [{text}]", self.reason())
  }
}

impl Error for InvalidSelectionElementError {}
