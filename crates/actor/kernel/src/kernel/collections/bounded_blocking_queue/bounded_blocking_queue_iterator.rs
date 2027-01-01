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

//! The iterator of a bounded blocking queue.

use alloc::vec::Vec;

use super::{
  backing_queue::BackingQueue, queue_iterator_error::QueueIteratorError, tagged::Tagged, BoundedBlockingQueue,
};
use crate::kernel::drop_one_by_one::DropOneByOne;

/// Iterates over copies of the elements a [`BoundedBlockingQueue`] held when
/// [`iterator`](BoundedBlockingQueue::iterator) made it, the iterator of
/// Pekko's `BoundedBlockingQueue`. It does not see later changes to the
/// queue.
pub struct BoundedBlockingQueueIterator<'a, E, B> {
  queue: &'a BoundedBlockingQueue<E, B>,
  elements: DropOneByOne<Vec<Tagged<E>>>,
  at: usize,
  last: Option<usize>,
}

impl<'a, E, B: BackingQueue<Tagged<E>>> BoundedBlockingQueueIterator<'a, E, B> {
  pub(super) const fn new(queue: &'a BoundedBlockingQueue<E, B>, elements: Vec<Tagged<E>>) -> Self {
    Self { queue, elements: DropOneByOne(elements), at: 0, last: None }
  }

  /// Returns whether [`next`](Iterator::next) has another element
  /// (`hasNext`).
  #[must_use]
  pub fn has_next(&self) -> bool {
    self.at < self.elements.len()
  }

  /// Removes from the queue the element that `next` returned last, if the
  /// queue still holds it, and wakes a caller waiting for room when it
  /// removed it (`remove`). As Pekko removes that very object (`eq`), this
  /// removes that very element: the insert told by the serial it was tagged
  /// with ([`Tagged`]), or the element the queue's identity
  /// ([`BoundedBlockingQueue::with_identity`]) says is the same object as the
  /// copy `next` returned. An equal element that is another object is not
  /// it.
  ///
  /// # Errors
  ///
  /// Returns [`QueueIteratorError::NothingToRemove`] when `next` has not
  /// returned an element since the iterator was made or since the last
  /// `remove` (`BoundedBlockingQueue.scala:262`). The queue stays as it is.
  pub fn remove(&mut self) -> Result<(), QueueIteratorError> {
    let last = self.last.take().ok_or(QueueIteratorError::NothingToRemove)?;
    self.queue.remove_iterated(&self.elements[last]);
    Ok(())
  }
}

impl<E: Clone, B> Iterator for BoundedBlockingQueueIterator<'_, E, B> {
  type Item = E;

  fn next(&mut self) -> Option<E> {
    let element = self.elements.get(self.at)?.element().clone();
    self.last = Some(self.at);
    self.at += 1;
    Some(element)
  }
}
