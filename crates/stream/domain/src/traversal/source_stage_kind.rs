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

//! Kinds of the stage of a source (`TraversalBuilder.scala:359-443`).

/// What a source stage shows of its elements before it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceStageKind {
  /// It has no element (`EmptySource`).
  Empty,
  /// It has one element (`SingleSource`).
  Single,
  /// It has its elements already (`IterableSource`).
  Iterable,
  /// It has a failure (`FailedSource`).
  Failed,
  /// It shows nothing.
  Other,
}

impl SourceStageKind {
  /// Selects the stage of a source of `count` elements that are there already (`Source.scala:437-445`).
  #[must_use]
  pub const fn of_element_count(count: usize) -> Self {
    match count {
      | 0 => Self::Empty,
      | 1 => Self::Single,
      | _ => Self::Iterable,
    }
  }
}
