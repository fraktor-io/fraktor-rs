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

//! A backing queue that keeps its elements in priority order.

use alloc::{collections::BinaryHeap, vec::Vec};
use core::cmp::{Ordering, Reverse};

use super::backing_queue::BackingQueue;
use crate::kernel::user_value::UserValue;

#[cfg(test)]
#[path = "priority_backing_queue_test.rs"]
mod tests;

/// A [`BackingQueue`] whose head is its least element, `java.util.PriorityQueue`
/// as `BoundedPriorityMailbox` wraps it, or, when stable, Pekko's
/// `StablePriorityQueue` as `BoundedStablePriorityMailbox` wraps it: equal
/// elements then leave in the order they came (`PriorityQueueStabilizer`).
/// Without stability the order of equal elements is unspecified, as in Java.
pub struct PriorityBackingQueue<E> {
  // Each element keeps the panic of its drop inside, so the heap may drop several in one go.
  entries: BinaryHeap<Reverse<Ranked<UserValue<E>>>>,
  next_seq: u64,
  stable: bool,
}

/// An element with the number of its arrival, Pekko's
/// `PriorityQueueStabilizer.WrappedElement`.
struct Ranked<E> {
  element: E,
  seq: u64,
}

impl<E: Ord> PartialEq for Ranked<UserValue<E>> {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl<E: Ord> Eq for Ranked<UserValue<E>> {}

impl<E: Ord> PartialOrd for Ranked<UserValue<E>> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl<E: Ord> Ord for Ranked<UserValue<E>> {
  // `WrappedElementComparator`: the element first, then the arrival.
  fn cmp(&self, other: &Self) -> Ordering {
    E::cmp(&self.element, &other.element).then(self.seq.cmp(&other.seq))
  }
}

impl<E: Ord> PriorityBackingQueue<E> {
  /// Creates an empty queue in which equal elements leave in no particular
  /// order (`java.util.PriorityQueue`).
  #[must_use]
  pub const fn new() -> Self {
    Self { entries: BinaryHeap::new(), next_seq: 0, stable: false }
  }

  /// Creates an empty queue in which equal elements leave in the order they
  /// came (`StablePriorityQueue`).
  #[must_use]
  pub const fn stable() -> Self {
    Self { entries: BinaryHeap::new(), next_seq: 0, stable: true }
  }

  // `BinaryHeap::retain` keeps every element it has not looked at, and the
  // heap order, when `keep` panics.
  fn rebuild(&mut self, mut keep: impl FnMut(&E) -> bool) -> bool {
    let before = self.entries.len();
    self.entries.retain(|Reverse(ranked)| keep(&ranked.element));
    self.entries.len() != before
  }
}

impl<E: Ord> Default for PriorityBackingQueue<E> {
  fn default() -> Self {
    Self::new()
  }
}

impl<E: Ord> BackingQueue<E> for PriorityBackingQueue<E> {
  fn offer(&mut self, element: E) -> Result<(), E> {
    let seq = if self.stable { self.next_seq } else { 0 };
    self.next_seq = self.next_seq.wrapping_add(1);
    self.entries.push(Reverse(Ranked { element: UserValue::new(element), seq }));
    Ok(())
  }

  fn poll(&mut self) -> Option<E> {
    self.entries.pop().map(|Reverse(ranked)| ranked.element.into_inner())
  }

  fn peek(&self) -> Option<E>
  where
    E: Clone,
  {
    self.entries.peek().map(|Reverse(ranked)| E::clone(&ranked.element))
  }

  fn size(&self) -> usize {
    self.entries.len()
  }

  fn clear(&mut self) {
    self.entries.clear();
  }

  fn remove_first(&mut self, matches: &mut dyn FnMut(&E) -> bool) -> bool {
    let mut found = false;
    self.rebuild(|element| {
      if !found && matches(element) {
        found = true;
        return false;
      }
      true
    })
  }

  fn any(&self, matches: &mut dyn FnMut(&E) -> bool) -> bool {
    self.entries.iter().any(|Reverse(ranked)| matches(&ranked.element))
  }

  fn retain_where(&mut self, keep: &mut dyn FnMut(&E) -> bool) -> bool {
    self.rebuild(|element| keep(element))
  }

  /// Returns copies of the elements in the order `poll` takes them.
  fn to_vec(&self) -> Vec<E>
  where
    E: Clone,
  {
    let mut ranked: Vec<&Ranked<UserValue<E>>> = self.entries.iter().map(|Reverse(ranked)| ranked).collect();
    ranked.sort();
    ranked.into_iter().map(|ranked| E::clone(&ranked.element)).collect()
  }
}
