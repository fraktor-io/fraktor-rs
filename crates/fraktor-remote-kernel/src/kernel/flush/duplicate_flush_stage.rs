// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Inbound stage that duplicates each `Flush` marker across all lanes (`Codecs.scala:797-857`).

use alloc::collections::VecDeque;

use super::FlushItem;

/// Duplicates each inbound [`FlushItem::Flush`] across lanes `0..number_of_lanes` while passing
/// non-flush messages through on their original lane (`DuplicateFlush`).
#[derive(Debug, Clone)]
pub struct DuplicateFlushStage {
  number_of_lanes: usize,
  pending: VecDeque<FlushItem>,
}

impl DuplicateFlushStage {
  /// Creates a `DuplicateFlushStage` fanning flush markers out to `number_of_lanes` lanes.
  ///
  /// # Panics
  ///
  /// Panics when `number_of_lanes == 0`.
  #[must_use]
  pub fn new(number_of_lanes: usize) -> Self {
    assert!(number_of_lanes > 0, "number_of_lanes must be greater than 0");
    Self { number_of_lanes, pending: VecDeque::new() }
  }

  /// Accepts an upstream item, expanding `Flush` into lanes `0..number_of_lanes` in order.
  pub fn push(&mut self, item: FlushItem) {
    match item {
      | FlushItem::Flush { .. } => self.pending.extend((0..self.number_of_lanes).map(|lane| FlushItem::Flush { lane })),
      | message @ FlushItem::Message { .. } => self.pending.push_back(message),
    }
  }

  /// Pulls the next downstream item, if any.
  pub fn pull(&mut self) -> Option<FlushItem> {
    self.pending.pop_front()
  }
}
