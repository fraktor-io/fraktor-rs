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

//! The buffered elements that the hub writes and its consumers read (`Hub.scala:588-598`).

use alloc::vec::Vec;
use core::mem;

use portable_atomic::{AtomicU32, Ordering};

use super::{consumer_event::ConsumerEvent, hub_event::HubEvent};
use crate::kernel::{
  buffer::{release, release_each},
  hub::hub_shared::HubShared,
  sync::{Arc, LockCell},
};

/// What a hub shares with its sources.
pub(super) type SharedRing<T> = HubShared<Ring<T>, ConsumerEvent, HubEvent>;

/// The last offset before the counter overflows, so that a mistake with the overflow shows at once.
pub(super) const FIRST_OFFSET: u32 = u32::MAX;

pub(super) enum RingSlot<T> {
  Element(Arc<T>),
  Completed,
}

impl<T> Clone for RingSlot<T> {
  fn clone(&self) -> Self {
    match self {
      | Self::Element(element) => Self::Element(element.clone()),
      | Self::Completed => Self::Completed,
    }
  }
}

/// A power of two of slots and the offset behind the newest one.
pub(super) struct Ring<T> {
  slots: LockCell<Vec<Option<RingSlot<T>>>>,
  tail: AtomicU32,
  mask: u32,
}

impl<T> Drop for Ring<T> {
  fn drop(&mut self) {
    release_each(self.slots.with(mem::take));
  }
}

impl<T> Ring<T> {
  pub(super) fn new(buffer_size: u32) -> Self {
    let slots = (0..buffer_size).map(|_| None).collect();
    Self { slots: LockCell::new(slots), tail: AtomicU32::new(FIRST_OFFSET), mask: buffer_size - 1 }
  }

  pub(super) fn tail(&self) -> u32 {
    self.tail.load(Ordering::Acquire)
  }

  /// Stores `slot` at the tail and publishes the new tail. Only the hub calls it.
  pub(super) fn publish(&self, slot: RingSlot<T>) {
    let tail = self.tail();
    let replaced = self.replace(tail, Some(slot));
    self.tail.store(tail.wrapping_add(1), Ordering::Release);
    release(replaced);
  }

  /// Releases the slot that every consumer has read.
  pub(super) fn clear(&self, offset: u32) {
    release(self.replace(offset, None));
  }

  /// Reads the slot at `offset`, or `None` at the tail (`poll`, `Hub.scala:864-867`).
  pub(super) fn poll(&self, offset: u32) -> Option<RingSlot<T>> {
    if offset == self.tail() {
      return None;
    }
    let index = self.index(offset);
    self.slots.with(|slots| slots[index].clone())
  }

  /// Returns the slot that `slot` replaced, to be dropped outside the lock.
  fn replace(&self, offset: u32, slot: Option<RingSlot<T>>) -> Option<RingSlot<T>> {
    let index = self.index(offset);
    self.slots.with(|slots| mem::replace(&mut slots[index], slot))
  }

  const fn index(&self, offset: u32) -> usize {
    (offset & self.mask) as usize
  }
}
