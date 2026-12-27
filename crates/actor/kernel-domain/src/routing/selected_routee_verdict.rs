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

//! Pure delivery verdict for a destination selected by a router.

#[cfg(test)]
#[path = "selected_routee_verdict_test.rs"]
mod tests;

use super::SelectedRouteeShape;

/// Delivery outcome for a selected router destination.
///
/// Apache Pekko v2.0.0 `Router.scala:55-62,71-99,128-143` and
/// `Broadcast.scala:37-39` distinguish three outcomes.
///
/// - [`Self::DeadLetters`]: the selection is absent or is a single borrowed or
///   owned `NoRoutee`; the router forwards the unwrapped message to dead
///   letters.
/// - [`Self::DropEmptyGroup`]: the selection is an empty `Several` slice
///   (`len == 0`, matching `SeveralRoutees(Nil)`); the router silently drops
///   the message without forwarding to dead letters.
/// - [`Self::Deliver`]: the selection is a concrete single routee (borrowed or
///   owned) or a non-empty `Several` group (`len > 0`); the router delivers
///   the message to the selected destination(s).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum SelectedRouteeVerdict {
  /// Forward the unwrapped message to the router's dead-letter sink.
  DeadLetters,
  /// Silently drop the message for an empty `Several` group (not dead letters).
  DropEmptyGroup,
  /// Deliver the message to the selected concrete routee or non-empty group.
  Deliver,
}

impl SelectedRouteeVerdict {
  /// Chooses the router's action for a selected destination.
  ///
  /// A broadcast to zero recipients is silent. Selecting `NoRoutee`
  /// instead sends the unwrapped message to dead letters.
  #[must_use]
  pub const fn classify(shape: SelectedRouteeShape) -> Self {
    match shape {
      | SelectedRouteeShape::Absent => Self::DeadLetters,
      | SelectedRouteeShape::Borrowed { is_no_routee } | SelectedRouteeShape::Owned { is_no_routee } => {
        if is_no_routee {
          Self::DeadLetters
        } else {
          Self::Deliver
        }
      },
      | SelectedRouteeShape::Several { len } => {
        if len == 0 {
          Self::DropEmptyGroup
        } else {
          Self::Deliver
        }
      },
    }
  }

  /// Returns `true` if and only if the router must forward the message to dead
  /// letters.
  ///
  /// Both [`Self::Deliver`] and [`Self::DropEmptyGroup`] return `false`.
  #[must_use]
  pub const fn is_no_routee(self) -> bool {
    matches!(self, Self::DeadLetters)
  }
}
