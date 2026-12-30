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

//! What `takeWhile` does with one element (`Ops.scala:160-168`).

/// The step of `takeWhile` for an element that the predicate has judged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakeWhileStep {
  /// Emit the element and go on.
  Emit,
  /// Emit the element and complete the stage.
  EmitAndComplete,
  /// Complete the stage without emitting the element.
  Complete,
}

impl TakeWhileStep {
  /// Returns the step for an element for which the predicate answered `holds`.
  ///
  /// The first element that the predicate refuses completes the stage, and is emitted only if
  /// `inclusive` (`Ops.scala:163-168`).
  #[must_use]
  pub const fn of(holds: bool, inclusive: bool) -> Self {
    match (holds, inclusive) {
      | (true, _) => Self::Emit,
      | (false, true) => Self::EmitAndComplete,
      | (false, false) => Self::Complete,
    }
  }
}
