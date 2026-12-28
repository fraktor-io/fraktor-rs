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

//! Demand of one `MergeHub` producer (`Hub.scala:379-382,406-414,425-431`).

/// How many elements a producer may still ask its upstream for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerDemand {
  remaining: usize,
}

impl ProducerDemand {
  /// Demand of a new producer: its whole buffer.
  #[must_use]
  pub const fn new(buffer_size: usize) -> Self {
    Self { remaining: buffer_size }
  }

  /// Uses one demand, or returns `None` when there is none left.
  #[must_use]
  pub const fn take_one(self) -> Option<Self> {
    if self.remaining == 0 {
      return None;
    }
    Some(Self { remaining: self.remaining - 1 })
  }

  /// Adds the demand that the hub has sent.
  #[must_use]
  pub const fn add(self, more: usize) -> Self {
    Self { remaining: self.remaining + more }
  }
}
