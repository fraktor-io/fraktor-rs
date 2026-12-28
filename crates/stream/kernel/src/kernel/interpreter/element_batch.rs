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

//! The elements that cross an island boundary, in order (`OnNextBatch`,
//! `ActorGraphInterpreter.scala:125-138,451-505`).

use alloc::{boxed::Box, collections::VecDeque};
use core::mem;

use super::{element_cell::ElementCell, element_payload::ElementPayload, element_run::ElementRun};

#[cfg(test)]
#[path = "element_batch_test.rs"]
mod tests;

/// A queue of elements whose type is not known here.
///
/// Pekko queues references to objects that exist already. A push of a typed element makes no such
/// object here, so the elements of one type lie side by side in a run. An element that came in a box
/// keeps its box, and so does every element behind it until the queue is empty again.
pub(crate) struct ElementBatch {
  /// Room for so many elements is allocated with the first one.
  capacity: usize,
  run: Option<Box<dyn ElementRun>>,
  /// Holds every element of the queue, or none.
  mixed: VecDeque<ElementPayload>,
}

impl ElementBatch {
  pub(crate) const fn new(capacity: usize) -> Self {
    Self { capacity, run: None, mixed: VecDeque::new() }
  }

  pub(crate) fn len(&self) -> usize {
    self.mixed.len() + self.run.as_ref().map_or(0, |run| run.len())
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Returns the elements and leaves an empty queue, which holds no memory.
  pub(crate) fn take(&mut self) -> Self {
    let empty = Self::new(self.capacity);
    mem::replace(self, empty)
  }

  /// Appends `payload`, and returns its cell if the element has moved out of it. No element is dropped.
  pub(crate) fn push(&mut self, payload: ElementPayload) -> Option<Box<dyn ElementCell>> {
    let payload = match payload {
      | ElementPayload::Cell(mut cell) if self.mixed.is_empty() => {
        if cell.append_to(&mut self.run, self.capacity) {
          return Some(cell);
        }
        ElementPayload::Cell(cell)
      },
      | payload => payload,
    };
    self.push_mixed(payload);
    None
  }

  /// Moves the first element of `other` to the end of this queue. No element is dropped.
  pub(crate) fn push_first_of(&mut self, other: &mut Self) {
    if other.mixed.is_empty() && self.mixed.is_empty() {
      if let Some(run) = &mut other.run {
        if run.move_first(&mut self.run, self.capacity) {
          return;
        }
      }
    }
    if let Some(payload) = other.pop(&mut None) {
      drop(self.push(payload));
    }
  }

  /// Removes the first element. It moves into `spare` if that is an empty cell for its type.
  pub(crate) fn pop(&mut self, spare: &mut Option<Box<dyn ElementCell>>) -> Option<ElementPayload> {
    match self.mixed.pop_front() {
      | Some(payload) => Some(payload),
      | None => self.run.as_mut()?.pop(spare),
    }
  }

  fn push_mixed(&mut self, payload: ElementPayload) {
    if self.mixed.capacity() == 0 {
      self.mixed.reserve(self.capacity);
    }
    if let Some(run) = &mut self.run {
      while let Some(earlier) = run.pop(&mut None) {
        self.mixed.push_back(earlier);
      }
    }
    self.mixed.push_back(payload);
  }
}
