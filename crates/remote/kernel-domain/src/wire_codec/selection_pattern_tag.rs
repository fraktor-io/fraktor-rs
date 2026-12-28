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

//! The kinds of path element in an actor selection (`ContainerFormats.proto:31-35`,
//! `MessageContainerSerializer.scala:55-62,85-89`).

/// A `ContainerFormats.PatternType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionPatternTag {
  /// `PARENT = 0`.
  Parent,
  /// `CHILD_NAME = 1`.
  ChildName,
  /// `CHILD_PATTERN = 2`.
  ChildPattern,
}

impl SelectionPatternTag {
  /// The tag with the wire number `raw`; `None` outside `0..=2`.
  #[must_use]
  pub const fn from_wire(raw: u64) -> Option<Self> {
    match raw {
      | 0 => Some(Self::Parent),
      | 1 => Some(Self::ChildName),
      | 2 => Some(Self::ChildPattern),
      | _ => None,
    }
  }

  /// The wire number of the tag.
  #[must_use]
  pub const fn to_wire(self) -> u64 {
    match self {
      | Self::Parent => 0,
      | Self::ChildName => 1,
      | Self::ChildPattern => 2,
    }
  }
}
