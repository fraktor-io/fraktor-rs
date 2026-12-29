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

//! Where a message for work pulling goes when it arrives or leaves the stash.

/// What a work pulling producer controller does with a message
/// (`WorkPullingProducerControllerImpl.scala:304-340, 414-468`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkPullingRoute {
  /// Nobody asked for the message, which fails the controller.
  Refuse,
  /// No worker can take the message, and it waits in the stash.
  Stash,
  /// No worker can take the message and the stash is full, which fails the controller.
  Overflow,
  /// A worker gets the message now.
  Send,
  /// A worker is chosen, and gets the message when the durable queue has stored it.
  Store,
}

impl WorkPullingRoute {
  /// Decides about a message that no durable queue has stored yet.
  ///
  /// Only a controller without a durable queue refuses a message that it did not `request`. A
  /// message that `was_stashed` answered an earlier request.
  #[must_use]
  pub const fn decide(
    is_durable: bool,
    requested: bool,
    was_stashed: bool,
    has_worker: bool,
    stash_is_full: bool,
  ) -> Self {
    if !is_durable && !requested && !was_stashed {
      Self::Refuse
    } else if has_worker {
      if is_durable {
        Self::Store
      } else {
        Self::Send
      }
    } else if stash_is_full {
      Self::Overflow
    } else {
      Self::Stash
    }
  }
}
