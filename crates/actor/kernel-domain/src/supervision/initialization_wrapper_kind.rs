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

//! The wrapper that an initialization failure is raised with.

use core::fmt;

/// Which `ActorInitializationException` an initialization failure is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InitializationWrapperKind {
  /// Raised around what the constructor or `preStart` threw
  /// (`ActorCell.scala:694-699`).
  Creation,
  /// Raised around what the creation of the mailbox queue threw
  /// (`dungeon/Dispatch.scala:117-125`).
  CellCreation,
  /// The exception itself, which names an actor.
  Whole,
  /// The exception itself, which arrived without an actor.
  Nameless,
  /// The exception itself, raised without an actor from a running actor.
  Raised,
}

impl fmt::Debug for InitializationWrapperKind {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Creation => f.write_str("Creation"),
      | Self::CellCreation => f.write_str("CellCreation"),
      | Self::Whole => f.write_str("Whole"),
      | Self::Nameless => f.write_str("Nameless"),
      | Self::Raised => f.write_str("Raised"),
    }
  }
}

impl InitializationWrapperKind {
  /// Returns whether the exception was raised around what the start of the
  /// actor threw.
  #[must_use]
  pub const fn wraps_start(self) -> bool {
    match self {
      | Self::Creation | Self::CellCreation => true,
      | Self::Whole | Self::Nameless | Self::Raised => false,
    }
  }
}
