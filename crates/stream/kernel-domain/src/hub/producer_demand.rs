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

//! Demand of one `MergeHub` producer (`Hub.scala:201,211-222,379-430`).

/// How many elements a producer may still send, and when the hub gives it more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerDemand {
  buffer_size: usize,
  remaining: usize,
  until_next_signal: usize,
}

impl ProducerDemand {
  /// Demand of a new producer: the whole buffer (`Hub.scala:381`), or `None` for an empty one
  /// (`:194`).
  #[must_use]
  pub const fn new(buffer_size: usize) -> Option<Self> {
    if buffer_size == 0 {
      return None;
    }
    Some(Self { buffer_size, remaining: buffer_size, until_next_signal: Self::threshold(buffer_size) })
  }

  // Half of the buffer, rounded up (`Hub.scala:201`).
  const fn threshold(buffer_size: usize) -> usize {
    buffer_size / 2 + buffer_size % 2
  }

  /// Uses one demand for an element, or returns `None` when there is none left (`Hub.scala:406-414`).
  #[must_use]
  pub const fn take_one(self) -> Option<Self> {
    if self.remaining == 0 {
      return None;
    }
    Some(Self { remaining: self.remaining - 1, ..self })
  }

  /// Counts an element that the hub has read. Every threshold-th one gives that much demand back
  /// (`Hub.scala:215-221`, `:425-430`).
  ///
  /// Call it once for each element that [`take_one`](Self::take_one) let through.
  #[must_use]
  pub const fn on_read(self) -> Self {
    if self.until_next_signal > 1 {
      return Self { until_next_signal: self.until_next_signal - 1, ..self };
    }
    let threshold = Self::threshold(self.buffer_size);
    Self { remaining: self.remaining + threshold, until_next_signal: threshold, ..self }
  }
}
