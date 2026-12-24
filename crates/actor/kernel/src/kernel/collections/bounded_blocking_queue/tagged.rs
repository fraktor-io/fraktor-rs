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

//! An element of a bounded blocking queue with the serial of its insert.

use core::cmp::Ordering;

use portable_atomic::Ordering as AtomicOrdering;

use crate::kernel::sync::SharedU64;

/// The serials handed out so far. Each new [`Tagged`] takes the next.
static NEXT_SERIAL: SharedU64 = SharedU64::new(0);

/// An element as a [`BoundedBlockingQueue`](super::BoundedBlockingQueue)
/// keeps it in its backing queue, with a serial of its own (#1768).
///
/// Pekko's queue holds references, and its iterator's `remove` takes out the
/// very object `next` returned (`BoundedBlockingQueue.scala:265-276`, by
/// `eq`). A Rust element is a value with no identity, so each element gets a
/// serial when it is tagged, a copy keeps it, and the iterator removes the
/// element with the serial of the one it returned. Two elements tagged apart
/// never share a serial, as two objects are never the same reference.
///
/// Comparing two tagged elements compares the elements (Java's `equals` and
/// a comparator), not the serials.
#[derive(Clone, Debug)]
pub struct Tagged<E> {
  serial: u64,
  element: E,
}

impl<E> Tagged<E> {
  /// Tags `element` with a serial no other tagged element has.
  #[must_use]
  pub fn new(element: E) -> Self {
    Self { serial: NEXT_SERIAL.fetch_add(1, AtomicOrdering::Relaxed), element }
  }

  /// Returns the element.
  #[must_use]
  pub const fn element(&self) -> &E {
    &self.element
  }

  /// Returns the element, dropping the tag.
  #[must_use]
  pub fn into_element(self) -> E {
    self.element
  }

  /// Returns whether `other` is this element or a copy of it, which Pekko
  /// tells by `eq`.
  #[must_use]
  pub const fn is_same_as(&self, other: &Self) -> bool {
    self.serial == other.serial
  }

  /// Returns the insert serial of this tagged element.
  #[must_use]
  pub(crate) const fn serial(&self) -> u64 {
    self.serial
  }
}

impl<E: PartialEq> PartialEq for Tagged<E> {
  fn eq(&self, other: &Self) -> bool {
    self.element == other.element
  }
}

impl<E: Eq> Eq for Tagged<E> {}

impl<E: PartialOrd> PartialOrd for Tagged<E> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    self.element.partial_cmp(&other.element)
  }
}

impl<E: Ord> Ord for Tagged<E> {
  fn cmp(&self, other: &Self) -> Ordering {
    self.element.cmp(&other.element)
  }
}
