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

//! Nodes that are on no list any more.

use alloc::boxed::Box;
use core::marker::PhantomData;
use core::mem;
use core::ptr;

use super::{ListNode, NONE};

/// Nodes that have one owner, each linked to the next, whatever their order.
///
/// Mirrors what Pekko's `LatestFirstSystemMessageList` and
/// `EarliestFirstSystemMessageList` share, `SystemMessageList`
/// (`SystemMessage.scala:29-46`).
pub(super) struct Chain<T> {
  first: usize,
  nodes: PhantomData<Box<ListNode<T>>>,
}

impl<T> Chain<T> {
  /// Returns the chain whose first node is at `first`, or an empty one for
  /// [`NONE`].
  ///
  /// # Safety
  ///
  /// The nodes from `first` on belong to the caller, who gives them up. Each
  /// came from a `Box` whose address was exposed, and its link leads to the
  /// next or is [`NONE`].
  pub(super) const unsafe fn at(first: usize) -> Self {
    Self { first, nodes: PhantomData }
  }

  pub(super) fn is_empty(&self) -> bool {
    self.first == NONE
  }

  /// Takes the first node off the chain.
  pub(super) fn pop(&mut self) -> Option<Box<ListNode<T>>> {
    if self.is_empty() {
      return None;
    }
    // SAFETY: the chain owns the node at `first`, whose address was exposed
    // when the node was given up, and lets go of it here.
    let node = unsafe { Box::from_raw(ptr::with_exposed_provenance_mut::<ListNode<T>>(self.first)) };
    self.first = node.link;
    Some(node)
  }
}

impl<T> Drop for Chain<T> {
  fn drop(&mut self) {
    let rest = RestOnUnwind(self);
    while rest.0.pop().is_some() {}
    mem::forget(rest);
  }
}

/// Drops the rest of a chain when a value of it panics as it is dropped.
struct RestOnUnwind<'a, T>(&'a mut Chain<T>);

impl<T> Drop for RestOnUnwind<'_, T> {
  fn drop(&mut self) {
    while self.0.pop().is_some() {}
  }
}
