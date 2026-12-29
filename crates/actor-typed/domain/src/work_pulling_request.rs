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

//! Whether a work pulling producer controller asks its producer for a message.

/// What becomes of the request to the producer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkPullingRequest {
  /// The producer is asked for a message.
  Ask,
  /// The producer was asked before and has not answered.
  KeepOpen,
  /// No request is open until a worker has demand.
  Wait,
}

impl WorkPullingRequest {
  /// Decides after a worker got a message (`WorkPullingProducerControllerImpl.scala:360-389`).
  ///
  /// `requested` is true while a request is open, `has_more_demand` when another worker has demand
  /// too, and `stash_is_empty` when no message waits. Returns nothing for a message that no request
  /// and no stash accounts for, which only a controller without a durable queue can get.
  #[must_use]
  pub const fn after_message(
    is_durable: bool,
    requested: bool,
    was_stashed: bool,
    has_more_demand: bool,
    stash_is_empty: bool,
  ) -> Option<Self> {
    if requested {
      if was_stashed {
        // The message was unstashed, and does not answer the open request.
        Some(Self::KeepOpen)
      } else if has_more_demand {
        Some(Self::Ask)
      } else {
        Some(Self::Wait)
      }
    } else if was_stashed {
      if has_more_demand && stash_is_empty {
        Some(Self::Ask)
      } else {
        Some(Self::Wait)
      }
    } else if is_durable {
      Some(Self::Wait)
    } else {
      None
    }
  }

  /// Decides when a worker has demand and no message waits
  /// (`WorkPullingProducerControllerImpl.scala:552-560`).
  #[must_use]
  pub const fn after_demand(requested: bool) -> Self {
    if requested {
      Self::KeepOpen
    } else {
      Self::Ask
    }
  }

  /// Whether a request is open afterwards.
  #[must_use]
  pub const fn is_open(self) -> bool {
    !matches!(self, Self::Wait)
  }
}
