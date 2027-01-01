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

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{element_cell::ElementCell, element_payload::ElementPayload, element_run::ElementRun};
use crate::kernel::error::StreamError;

#[cfg(test)]
#[path = "element_batch_test.rs"]
mod tests;

/// A queue of elements whose type is not known here.
///
/// Pekko queues references to objects that exist already. A push of a typed element makes no such
/// object here, so the elements of one type lie side by side in a run. Every other element stays in
/// the box or cell in which it came, and does not move the run.
pub(crate) struct ElementBatch {
  /// Room for so many elements is allocated with the first one.
  capacity: usize,
  run: Option<Box<dyn ElementRun>>,
  /// The elements that are not in the run, each with the number of elements of the run between it and
  /// the one before it. What is left of the run comes behind them all.
  others: DropOneByOne<VecDeque<(usize, ElementPayload)>>,
  /// The sum of the numbers in `others`.
  counted: usize,
}

impl ElementBatch {
  pub(crate) const fn new(capacity: usize) -> Self {
    Self { capacity, run: None, others: DropOneByOne(VecDeque::new()), counted: 0 }
  }

  pub(crate) fn len(&self) -> usize {
    self.others.len() + self.run_len()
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
      | ElementPayload::Cell(mut cell) => {
        if cell.append_to(&mut self.run, self.capacity) {
          return Some(cell);
        }
        ElementPayload::Cell(cell)
      },
      | payload => payload,
    };
    self.push_other(payload);
    None
  }

  /// Moves the first element of `other` to the end of this queue. It goes from run to run, or keeps
  /// its box or cell. No element is dropped.
  pub(crate) fn push_first_of(&mut self, other: &mut Self) {
    if other.starts_with_run() {
      if let Some(run) = &mut other.run {
        if run.move_first(&mut self.run, self.capacity) {
          other.count_off();
          return;
        }
      }
    }
    if let Some(payload) = other.pop(&mut None) {
      self.push_other(payload);
    }
  }

  /// Removes the first element. One from the run moves into `spare` if that is an empty cell for its
  /// type.
  pub(crate) fn pop(&mut self, spare: &mut Option<Box<dyn ElementCell>>) -> Option<ElementPayload> {
    if !self.starts_with_run() {
      return self.others.pop_front().map(|(_, payload)| payload);
    }
    let payload = self.run.as_mut()?.pop(spare)?;
    self.count_off();
    Some(payload)
  }

  fn run_len(&self) -> usize {
    self.run.as_ref().map_or(0, |run| run.len())
  }

  /// Whether the first element is in the run, if there is one.
  fn starts_with_run(&self) -> bool {
    self.others.front().is_none_or(|(ahead, _)| *ahead > 0)
  }

  /// The first element of the run has left.
  fn count_off(&mut self) {
    if let Some((ahead, _)) = self.others.front_mut() {
      *ahead -= 1;
      self.counted -= 1;
    }
  }

  fn push_other(&mut self, payload: ElementPayload) {
    if self.others.capacity() == 0 {
      self.others.reserve(self.capacity);
    }
    let run_len = self.run_len();
    self.others.push_back((run_len - self.counted, payload));
    self.counted = run_len;
  }
}

impl Drop for ElementBatch {
  /// Drops the elements one by one, so that one whose destructor panics keeps no other, and goes on with the
  /// first panic after that.
  fn drop(&mut self) {
    let (mut outcome, mut spare) = (Ok(()), None);
    while let Some(payload) = self.pop(&mut spare) {
      StreamError::release(&mut outcome, || match payload {
        | ElementPayload::Boxed(element) => drop(element),
        | ElementPayload::Cell(mut cell) => {
          cell.clear();
          spare = Some(cell);
        },
      });
    }
    StreamError::raise(outcome);
  }
}
