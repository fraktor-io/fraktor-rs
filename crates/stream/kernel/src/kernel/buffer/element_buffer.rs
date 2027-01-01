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

//! A queue of elements that a stage can let go of at any time.

use alloc::{
  collections::{vec_deque::Iter, VecDeque},
  vec::Vec,
};
use core::{iter, mem};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::release_each;

/// The elements that a stage holds back, oldest first (`Buffer`, `Buffers.scala:24-39`).
///
/// It releases them one by one when it is cleared or dropped, whichever destructors panic.
#[derive(Debug)]
pub(crate) struct ElementBuffer<T>(DropOneByOne<VecDeque<T>>);

impl<T> ElementBuffer<T> {
  pub(crate) const fn new() -> Self {
    Self(DropOneByOne(VecDeque::new()))
  }

  pub(crate) fn with_capacity(capacity: usize) -> Self {
    Self(DropOneByOne(VecDeque::with_capacity(capacity)))
  }

  pub(crate) fn len(&self) -> usize {
    self.0.len()
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  pub(crate) fn front(&self) -> Option<&T> {
    self.0.front()
  }

  pub(crate) fn iter(&self) -> Iter<'_, T> {
    self.0.iter()
  }

  pub(crate) fn push_back(&mut self, element: T) {
    self.0.push_back(element);
  }

  pub(crate) fn pop_front(&mut self) -> Option<T> {
    self.0.pop_front()
  }

  pub(crate) fn pop_back(&mut self) -> Option<T> {
    self.0.pop_back()
  }

  /// Hands all elements to the caller.
  pub(crate) fn take_all(&mut self) -> Vec<T> {
    mem::take(&mut *self.0).into()
  }

  /// Releases the `count` oldest elements.
  pub(crate) fn release_front(&mut self, count: usize) {
    release_each(iter::from_fn(|| self.0.pop_front()).take(count));
  }

  /// Releases all elements (`clear`, `Buffers.scala:36`).
  pub(crate) fn clear(&mut self) {
    if mem::needs_drop::<T>() {
      release_each(iter::from_fn(|| self.0.pop_front()));
    } else {
      self.0.clear();
    }
  }
}

// The elements so far go one by one as well when the iterator panics.
impl<T> FromIterator<T> for ElementBuffer<T> {
  fn from_iter<I: IntoIterator<Item = T>>(elements: I) -> Self {
    let mut buffer = Self::new();
    elements.into_iter().for_each(|element| buffer.push_back(element));
    buffer
  }
}

impl<T> Default for ElementBuffer<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> Drop for ElementBuffer<T> {
  fn drop(&mut self) {
    self.clear();
  }
}
