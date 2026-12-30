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

//! How many elements the publisher asks its upstream for (`SubscriberManagement.scala:172-187,205-207`).

/// `pendingFromUpstream`: the elements that were requested from upstream and have not arrived yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UpstreamDemand {
  pending: u32,
}

impl UpstreamDemand {
  /// The most elements of one request (`Int.MaxValue`).
  const MAX_REQUEST: u32 = 0x7fff_ffff;

  /// Creates the demand of a publisher that has requested nothing.
  #[must_use]
  pub const fn new() -> Self {
    Self { pending: 0 }
  }

  /// Requests what the subscriber that wants most still misses, but no more than the buffer has room for
  /// (`requestFromUpstreamIfRequired`).
  ///
  /// `highest_demand` is the largest demand of a subscriber, and `room` is `maxAvailable` of the buffer.
  #[must_use]
  pub const fn after_request(self, highest_demand: i64, room: u32) -> Self {
    let wanted = if highest_demand <= 0 {
      0
    } else if highest_demand < room as i64 {
      highest_demand as u32
    } else {
      room
    };
    if wanted <= self.pending {
      return self;
    }
    let missing = wanted - self.pending;
    let requested = if missing > Self::MAX_REQUEST { Self::MAX_REQUEST } else { missing };
    Self { pending: self.pending + requested }
  }

  /// Records that one requested element has arrived, or returns `None` when nothing was requested.
  #[must_use]
  pub const fn after_element(self) -> Option<Self> {
    if self.pending == 0 {
      None
    } else {
      Some(Self { pending: self.pending - 1 })
    }
  }

  /// Returns `true` while a requested element has not arrived.
  #[must_use]
  pub const fn is_pending(self) -> bool {
    self.pending > 0
  }
}
