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

//! The registered subscribers, the newest first (`subscriptions`, `SubscriberManagement.scala:100-101`).

use alloc::{
  collections::{vec_deque::Iter, VecDeque},
  vec::Vec,
};
use core::mem;

use super::reader::Reader;
use crate::kernel::{buffer::RingCursors, error::OneByOne};

/// A plain list, because a publisher has few subscribers.
pub(super) struct Readers<T>(VecDeque<Reader<T>>);

impl<T> Readers<T> {
  pub(super) const fn new() -> Self {
    Self(VecDeque::new())
  }

  pub(super) fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  pub(super) fn iter(&self) -> Iter<'_, Reader<T>> {
    self.0.iter()
  }

  /// Returns the subscribers in the order in which they are served.
  pub(super) fn ids(&self) -> Vec<u64> {
    self.0.iter().map(|reader| reader.id).collect()
  }

  pub(super) fn add(&mut self, reader: Reader<T>) {
    self.0.push_front(reader);
  }

  pub(super) fn get_mut(&mut self, id: u64) -> Option<&mut Reader<T>> {
    self.0.iter_mut().find(|reader| reader.id == id)
  }

  pub(super) fn remove(&mut self, id: u64) -> Option<Reader<T>> {
    let index = self.0.iter().position(|reader| reader.id == id)?;
    self.0.remove(index)
  }

  /// Lets every subscriber go (`subscriptions = Nil`, `SubscriberManagement.scala:229`), which cannot fail.
  pub(super) fn clear(&mut self) {
    OneByOne::release(mem::take(&mut self.0));
  }
}

impl<T> Drop for Readers<T> {
  fn drop(&mut self) {
    self.clear();
  }
}

impl<T> RingCursors for Readers<T> {
  type Cursor = Reader<T>;
  type Key = u64;

  fn cursor_mut(&mut self, id: u64) -> Option<&mut Reader<T>> {
    self.get_mut(id)
  }

  fn for_each_cursor(&mut self, visit: impl FnMut(&mut Reader<T>)) {
    self.0.iter_mut().for_each(visit);
  }
}
