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

//! General overflow setting of a bounded typed persistence stash, projected onto the two choices of
//! [`TypedStashOverflowStrategy`](super::TypedStashOverflowStrategy) (`EventSourcedSettings.scala:113-122`).

/// Action taken when a command arrives for a full bounded stash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StashOverflowStrategy {
  /// Fails the actor on overflow.
  Fail,
  /// Keeps the actor running and returns the command so the host discards it (the default).
  Discard,
  /// Keeps the actor running and returns the command so the host replies to its sender.
  Reply,
}

impl StashOverflowStrategy {
  /// Returns whether a stash overflow stops the actor rather than keeping it running
  /// (`Eventsourced.scala:222-235`, `persistence/src/main/resources/reference.conf:20-23`).
  #[must_use]
  pub const fn stops_actor(self) -> bool {
    matches!(self, Self::Fail)
  }
}
