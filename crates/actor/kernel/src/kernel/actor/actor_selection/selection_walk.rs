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

//! What the delivery of a selection knows about the way it came.

/// The start of a delivery and whether a pattern has split it.
#[derive(Clone, Copy, Debug)]
pub(super) struct SelectionWalk {
  /// The selection arrived as a message, so its receiver can fail with an
  /// error. Otherwise this program told it.
  pub(super) received: bool,
  /// A pattern matched several actors on the way, or the sender said so
  /// (`ActorSelectionMessage.wildcardFanOut`).
  pub(super) fanned_out: bool,
}

impl SelectionWalk {
  /// The walk of a selection that this program tells.
  pub(super) const TOLD: Self = Self { received: false, fanned_out: false };

  /// The walk of a selection that an actor received as a message.
  pub(super) const fn received(fanned_out: bool) -> Self {
    Self { received: true, fanned_out }
  }

  /// The same walk behind a pattern that matched `matches` actors.
  pub(super) const fn after_pattern(self, matches: usize) -> Self {
    Self { fanned_out: self.fanned_out || matches > 1, ..self }
  }
}
