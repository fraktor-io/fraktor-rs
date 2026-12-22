// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Selection path elements matching `ContainerFormats.PatternType` (`ContainerFormats.proto:31-35`).

use alloc::string::String;

/// One step in an `ActorSelection` path (`SelectParent`, `SelectChildName`, `SelectChildPattern`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectionPathElement {
  /// Selects the parent actor (`PatternType.PARENT = 0`).
  Parent,
  /// Selects a direct child by exact name (`PatternType.CHILD_NAME = 1`).
  ChildName(String),
  /// Selects children by wildcard pattern (`PatternType.CHILD_PATTERN = 2`).
  ChildPattern(String),
}

impl SelectionPathElement {
  /// Protobuf enum number for `ContainerFormats.PatternType`.
  #[must_use]
  pub const fn pattern_type_number(&self) -> i32 {
    match self {
      | Self::Parent => 0,
      | Self::ChildName(_) => 1,
      | Self::ChildPattern(_) => 2,
    }
  }

  /// Optional matcher string (`None` for [`Self::Parent`]).
  #[must_use]
  pub fn matcher(&self) -> Option<&str> {
    match self {
      | Self::Parent => None,
      | Self::ChildName(name) | Self::ChildPattern(name) => Some(name.as_str()),
    }
  }
}
