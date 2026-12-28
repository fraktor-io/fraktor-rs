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

//! When a `MergeHub` sends new demand to one of its producers (`Hub.scala:201,211-222`).

/// Counts the elements of one producer that the hub has handed on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DemandSignal {
  threshold: usize,
  until_next: usize,
}

impl DemandSignal {
  /// The count for a buffer of `buffer_size` elements, or `None` for an empty one (`Hub.scala:194`).
  #[must_use]
  pub const fn new(buffer_size: usize) -> Option<Self> {
    if buffer_size == 0 {
      return None;
    }
    let threshold = Self::threshold_of(buffer_size);
    Some(Self { threshold, until_next: threshold })
  }

  // Half of the buffer, rounded up (`Hub.scala:201`).
  const fn threshold_of(buffer_size: usize) -> usize {
    buffer_size / 2 + buffer_size % 2
  }

  /// Counts one element, and returns the demand to send, which is due after every half of the buffer.
  #[must_use]
  pub const fn on_element(self) -> (Self, Option<usize>) {
    if self.until_next > 1 {
      return (Self { until_next: self.until_next - 1, ..self }, None);
    }
    (Self { until_next: self.threshold, ..self }, Some(self.threshold))
  }
}
