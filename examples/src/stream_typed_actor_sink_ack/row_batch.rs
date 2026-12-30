// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! State of the row writer.

use std::mem;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Accepted;

/// The rows that wait for the disk, and the acknowledgement that the writer holds back meanwhile.
#[derive(Default)]
pub(super) struct RowBatch {
  rows: usize,
  stored: usize,
  held_back: Option<ActorRef<Accepted>>,
  completed: bool,
}

impl RowBatch {
  /// Adds a row and answers whether the batch now has `size` rows and must go to the disk.
  ///
  /// A row that leaves room is acknowledged at once. The one that fills the batch is not.
  pub(super) fn add(&mut self, ack_to: ActorRef<Accepted>, size: usize) -> bool {
    self.rows += 1;
    let full = self.rows >= size;
    if full {
      self.held_back = Some(ack_to);
    } else {
      ack_to.tell(Accepted);
    }
    full
  }

  /// Counts the rows of the batch as stored and sends the acknowledgement that was held back.
  pub(super) fn store(&mut self) -> usize {
    self.stored += mem::take(&mut self.rows);
    if let Some(ack_to) = self.held_back.take() {
      ack_to.tell(Accepted);
    }
    self.stored
  }

  /// Remembers that no more rows arrive.
  pub(super) fn complete(&mut self) {
    self.completed = true;
  }

  /// Answers whether the stream completed and the disk has no full batch to store.
  pub(super) const fn is_finished(&self) -> bool {
    self.completed && self.held_back.is_none()
  }

  /// Returns how many rows are stored and how many wait.
  pub(super) const fn counts(&self) -> (usize, usize) {
    (self.stored, self.rows)
  }
}
