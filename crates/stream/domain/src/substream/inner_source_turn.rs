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

//! When `FlattenMerge` and `FlattenConcat` turn to an inner source that they read without running it
//! (`StreamOfStreams.scala:152-205`, `FlattenConcat.scala:139-216`).

/// What becomes of a value-presented inner source as soon as the stage has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InnerSourceTurn {
  /// Its first element, or its failure, goes downstream now.
  AtOnce,
  /// It takes a slot and waits for its turn.
  Queued,
  /// It has nothing to say and takes no slot.
  Discarded,
}

impl InnerSourceTurn {
  /// Decides for a source that shows elements, of which there is at least one if `has_next`.
  ///
  /// `ordered` tells `FlattenConcat` from `FlattenMerge`, `available` whether `out` has demand, and `waits`
  /// whether an element or a source waits for that demand already. `FlattenConcat` looks for an element only
  /// when it turns to the source, so a source without one waits as well (`FlattenConcat.scala:147-159`).
  #[must_use]
  pub const fn of_elements(ordered: bool, available: bool, waits: bool, has_next: bool) -> Self {
    match (available && !waits, has_next) {
      | (true, true) => Self::AtOnce,
      | (true, false) => Self::Discarded,
      | (false, true) => Self::Queued,
      | (false, false) => {
        if ordered {
          Self::Queued
        } else {
          Self::Discarded
        }
      },
    }
  }

  /// Decides for a source that shows a failure.
  ///
  /// `FlattenMerge` fails without regard to demand or to other sources (`StreamOfStreams.scala:204`).
  /// `FlattenConcat` lets the sources before it go first (`FlattenConcat.scala:210-215`).
  #[must_use]
  pub const fn of_failure(ordered: bool, available: bool, waits: bool) -> Self {
    if ordered && (waits || !available) {
      Self::Queued
    } else {
      Self::AtOnce
    }
  }
}
