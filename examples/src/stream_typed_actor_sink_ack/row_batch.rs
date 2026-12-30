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

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_domain::buffering::HeldBatch;

use super::Accepted;

/// The rows that wait for the disk, and the acknowledgement that the writer holds back meanwhile.
///
/// [`HeldBatch`] decides when the acknowledgement is held back and when the writer may finish.
pub(super) struct RowBatch {
  rows: HeldBatch,
  held_back: Option<ActorRef<Accepted>>,
}

impl RowBatch {
  /// Creates an empty batch that is full with `size` rows.
  pub(super) const fn new(size: usize) -> Self {
    Self { rows: HeldBatch::new(size), held_back: None }
  }

  /// Adds a row and answers whether the batch is now full and must go to the disk.
  ///
  /// A row that leaves room is acknowledged at once. The one that fills the batch is not.
  pub(super) fn add(&mut self, ack_to: ActorRef<Accepted>) -> bool {
    self.rows = self.rows.add();
    let full = self.rows.is_held();
    if full {
      self.held_back = Some(ack_to);
    } else {
      ack_to.tell(Accepted);
    }
    full
  }

  /// Counts the rows of the batch as stored and sends the acknowledgement that was held back.
  pub(super) fn store(&mut self) -> usize {
    self.rows = self.rows.store();
    if let Some(ack_to) = self.held_back.take() {
      ack_to.tell(Accepted);
    }
    self.rows.stored()
  }

  /// Remembers that no more rows arrive.
  pub(super) const fn complete(&mut self) {
    self.rows = self.rows.complete();
  }

  /// Answers whether the stream completed and the disk has no full batch to store.
  pub(super) const fn is_finished(&self) -> bool {
    self.rows.is_finished()
  }

  /// Returns how many rows are stored and how many wait.
  pub(super) const fn counts(&self) -> (usize, usize) {
    (self.rows.stored(), self.rows.waiting())
  }
}
