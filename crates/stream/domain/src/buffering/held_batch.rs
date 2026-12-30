// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The batch of an actor that acknowledges elements to `ActorRefBackpressureSinkStage`.

/// Counts the elements that wait to be stored, and tells when the receiver must hold an acknowledgement back.
///
/// The sink sends no element before the last one is acknowledged, but it sends the completion at once when its
/// buffer is empty (`ActorRefBackpressureSinkStage.scala:87-99`). So the receiver may finish only when it holds
/// no acknowledgement. The counts stop at `usize::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldBatch {
  size: usize,
  waiting: usize,
  stored: usize,
  held: bool,
  completed: bool,
}

impl HeldBatch {
  /// Creates an empty batch that is full with `size` elements, and with the first one when `size` is zero.
  #[must_use]
  pub const fn new(size: usize) -> Self {
    Self { size, waiting: 0, stored: 0, held: false, completed: false }
  }

  /// Adds an element. Its acknowledgement is held back when it fills the batch.
  #[must_use]
  pub const fn add(self) -> Self {
    let waiting = self.waiting.saturating_add(1);
    Self { size: self.size, waiting, stored: self.stored, held: waiting >= self.size, completed: self.completed }
  }

  /// Counts the waiting elements as stored and releases the acknowledgement.
  #[must_use]
  pub const fn store(self) -> Self {
    let stored = self.stored.saturating_add(self.waiting);
    Self { size: self.size, waiting: 0, stored, held: false, completed: self.completed }
  }

  /// Remembers that no more elements arrive.
  #[must_use]
  pub const fn complete(self) -> Self {
    Self { size: self.size, waiting: self.waiting, stored: self.stored, held: self.held, completed: true }
  }

  /// Returns `true` while the acknowledgement of the last element is held back.
  #[must_use]
  pub const fn is_held(self) -> bool {
    self.held
  }

  /// Returns `true` when no more elements arrive and no acknowledgement is held back.
  #[must_use]
  pub const fn is_finished(self) -> bool {
    self.completed && !self.held
  }

  /// Returns how many elements wait.
  #[must_use]
  pub const fn waiting(self) -> usize {
    self.waiting
  }

  /// Returns how many elements are stored.
  #[must_use]
  pub const fn stored(self) -> usize {
    self.stored
  }
}
