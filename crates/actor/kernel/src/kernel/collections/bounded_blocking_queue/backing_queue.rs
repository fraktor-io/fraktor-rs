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

//! The queue that a bounded blocking queue keeps its elements in.

use alloc::{collections::VecDeque, vec::Vec};
use core::mem;

use crate::kernel::drop_one_by_one::DropOneByOne;

#[cfg(test)]
#[path = "backing_queue_test.rs"]
mod tests;

/// The queue that a [`BoundedBlockingQueue`](super::BoundedBlockingQueue)
/// wraps, holding its elements as [`Tagged`](super::Tagged) ones, the `java.util.Queue` that Pekko's `BoundedBlockingQueue` takes as
/// its `backing`. Only the queue that owns it calls it, one call at a time.
///
/// The methods are those of `java.util.Queue` and `java.util.Collection`
/// that `BoundedBlockingQueue` calls. As in Java, `is_empty` asks `size`
/// unless a queue gives it its own body.
pub trait BackingQueue<E> {
  /// Adds `element` at the tail (`Queue.offer`, whose `false` this `Err` is).
  ///
  /// # Errors
  ///
  /// Returns `element` when the queue refuses it.
  fn offer(&mut self, element: E) -> Result<(), E>;

  /// Takes the head, or `None` when the queue is empty (`Queue.poll`).
  fn poll(&mut self) -> Option<E>;

  /// Returns a copy of the head without taking it (`Queue.peek`).
  fn peek(&self) -> Option<E>
  where
    E: Clone;

  /// Returns how many elements the queue holds (`Collection.size`).
  fn size(&self) -> usize;

  /// Returns whether the queue holds no element (`Collection.isEmpty`).
  fn is_empty(&self) -> bool {
    self.size() == 0
  }

  /// Removes every element (`Collection.clear`).
  fn clear(&mut self);

  /// Removes the first element that `matches`, and returns whether it found
  /// one (`Collection.remove`, and the iterator's `remove`).
  fn remove_first(&mut self, matches: &mut dyn FnMut(&E) -> bool) -> bool;

  /// Returns whether an element `matches` (`Collection.contains`).
  fn any(&self, matches: &mut dyn FnMut(&E) -> bool) -> bool;

  /// Keeps the elements that `keep` says to keep, removes the others, and
  /// returns whether it removed any (`Collection.removeAll` and
  /// `retainAll`).
  fn retain_where(&mut self, keep: &mut dyn FnMut(&E) -> bool) -> bool;

  /// Returns copies of the elements, head first (`Collection.toArray`).
  fn to_vec(&self) -> Vec<E>
  where
    E: Clone;

  /// Returns how many more elements the queue accepts, or `None` when it has
  /// no limit. Pekko asks `remainingCapacity` of a backing queue that is a
  /// `BlockingQueue`, and nothing of any other.
  fn remaining_capacity(&self) -> Option<usize> {
    None
  }

  /// Returns the address of the storage the queue keeps its elements in,
  /// which `drain_to` compares with that of the target, as Pekko compares
  /// the target with `backing` by `eq`. Two handles that share one storage
  /// return the same address.
  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

impl<E> BackingQueue<E> for VecDeque<E> {
  fn offer(&mut self, element: E) -> Result<(), E> {
    self.push_back(element);
    Ok(())
  }

  fn poll(&mut self) -> Option<E> {
    self.pop_front()
  }

  fn peek(&self) -> Option<E>
  where
    E: Clone,
  {
    self.front().cloned()
  }

  fn size(&self) -> usize {
    self.len()
  }

  fn clear(&mut self) {
    drop(DropOneByOne(mem::take(self)));
  }

  fn remove_first(&mut self, matches: &mut dyn FnMut(&E) -> bool) -> bool {
    match self.iter().position(matches) {
      | Some(at) => {
        drop(DropOneByOne(VecDeque::remove(self, at)));
        true
      },
      | None => false,
    }
  }

  fn any(&self, matches: &mut dyn FnMut(&E) -> bool) -> bool {
    self.iter().any(matches)
  }

  fn retain_where(&mut self, keep: &mut dyn FnMut(&E) -> bool) -> bool {
    // `keep` may panic, so it sees every element before the first one leaves.
    let verdicts: Vec<bool> = self.iter().map(keep).collect();
    if verdicts.iter().all(|&is_kept| is_kept) {
      return false;
    }
    let mut removed = DropOneByOne(Vec::new());
    for (element, is_kept) in mem::take(self).into_iter().zip(verdicts) {
      if is_kept {
        self.push_back(element);
      } else {
        removed.push(element);
      }
    }
    true
  }

  fn to_vec(&self) -> Vec<E>
  where
    E: Clone,
  {
    self.iter().cloned().collect()
  }
}
