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

//! What one subscriber gets next (`SubscriberManagement.scala:133-157,220-245`).

/// The next step of a subscriber that reads from the shared buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderStep {
  /// The subscriber gets its next element from the buffer.
  Dispatch,
  /// The subscriber has read everything and nothing more comes, so it completes without a request.
  Finish,
  /// The subscriber waits for an element or for its own request.
  Wait,
}

impl ReaderStep {
  /// Decides the step of a subscriber that has asked for `demand` elements and has `unread` ones left in
  /// the buffer. `completed` says that the upstream has completed.
  #[must_use]
  pub const fn of(demand: i64, unread: usize, completed: bool) -> Self {
    if unread == 0 {
      if completed {
        Self::Finish
      } else {
        Self::Wait
      }
    } else if demand > 0 {
      Self::Dispatch
    } else {
      Self::Wait
    }
  }
}
