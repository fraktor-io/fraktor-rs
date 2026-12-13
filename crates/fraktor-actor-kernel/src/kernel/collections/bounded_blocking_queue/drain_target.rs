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

//! The collection that `drain_to` moves the elements of a bounded blocking
//! queue into.

use alloc::{collections::VecDeque, vec::Vec};

/// A collection that `drain_to` adds the taken elements to, the
/// `java.util.Collection` that Pekko's `BoundedBlockingQueue.drainTo` takes.
pub trait DrainTarget<E> {
  /// Adds `element` (`Collection.add`).
  fn add(&mut self, element: E);

  /// Returns the address of the storage this collection adds to. `drain_to`
  /// refuses a target whose storage is the queue itself or its backing
  /// queue, as Pekko refuses `c eq this` and `c eq backing`.
  fn storage_address(&self) -> *const ();
}

impl<E> DrainTarget<E> for Vec<E> {
  fn add(&mut self, element: E) {
    self.push(element);
  }

  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

impl<E> DrainTarget<E> for VecDeque<E> {
  fn add(&mut self, element: E) {
    self.push_back(element);
  }

  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}
