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

//! How often a producer controller has asked its durable queue.

/// The number of an ask, from one (`ProducerControllerImpl.scala:215, 780`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableQueueAttempt(pub u32);

impl DurableQueueAttempt {
  /// The first ask.
  pub const FIRST: Self = Self(1);

  /// The ask after this one failed, or nothing when `limit` asks have failed and the controller
  /// gives up (`ProducerControllerImpl.scala:301-312, 590-603`).
  #[must_use]
  pub const fn retry(self, limit: u32) -> Option<Self> {
    if self.0 >= limit {
      None
    } else {
      Some(Self(self.0 + 1))
    }
  }
}
