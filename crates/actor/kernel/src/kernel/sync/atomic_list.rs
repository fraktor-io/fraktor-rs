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

//! A list that many threads put values on without a lock, and that one thread
//! takes them off all at once.

mod chain;
mod earliest_first;
mod latest_first;
mod list_node;

use alloc::boxed::Box;
use core::marker::PhantomData;
use core::mem;
use core::ops::ControlFlow;

use portable_atomic::{AtomicUsize, Ordering};

use chain::Chain;
pub(crate) use earliest_first::EarliestFirst;
pub(crate) use latest_first::LatestFirst;
pub(crate) use list_node::ListNode;

#[cfg(test)]
#[path = "atomic_list_test.rs"]
mod tests;

/// The front of a list that holds no value.
pub(crate) const NONE: usize = 0;
/// The front of a list that is closed. No node has this address.
pub(crate) const CLOSED: usize = 1;

const _: () = assert!(mem::align_of::<usize>() > CLOSED, "a node could have the address that says closed");

/// The values that senders have put on a list and nobody has taken yet, linked
/// from the latest to the earliest.
///
/// Pekko keeps a mailbox's system messages this way
/// (`DefaultSystemMessageQueue`, `Mailbox.scala:487-527`): a sender puts its
/// message in front with a compare-and-set, the run takes the whole list and
/// reverses it, and a mark in place of the front turns senders away once the
/// mailbox is closed.
///
/// **A sender on its way.** A sender links its node to the front it sees and
/// makes it the front with one compare-and-set. Until then nobody else knows
/// the node, so a sender that stops on its way holds up no other sender, no
/// taker, and no close. After a close it gets its value back.
///
/// **Links are addresses.** A taker may free a node that a sender has seen,
/// and a new node may get its address before that sender's compare-and-set.
/// The compare-and-set succeeds then, as it should: the node at that address
/// is the front. A pointer to the freed node must not be used to reach the new
/// one, so a link is an address with exposed provenance.
///
/// Whoever takes a value may be on another thread than whoever put it there,
/// so a value must be `Send`.
pub(crate) struct AtomicList<T: Send> {
  latest: AtomicUsize,
  /// The list owns its values, and threads share it only if they may share
  /// those.
  values: PhantomData<T>,
}

impl<T: Send> AtomicList<T> {
  /// Creates an empty list.
  pub(crate) const fn new() -> Self {
    Self { latest: AtomicUsize::new(NONE), values: PhantomData }
  }

  /// Puts `value` in front of the list.
  ///
  /// # Errors
  ///
  /// Hands the value back once the list is closed.
  pub(crate) fn push(&self, value: T) -> Result<(), T> {
    let mut node = self.link(ListNode::new(value));
    loop {
      match self.publish(node) {
        | ControlFlow::Break(outcome) => return outcome,
        | ControlFlow::Continue(relinked) => node = relinked,
      }
    }
  }

  /// The first step of a push: links `node` to the front it sees.
  pub(crate) fn link(&self, mut node: Box<ListNode<T>>) -> Box<ListNode<T>> {
    node.link = self.front();
    node
  }

  /// The second step of a push: makes `node` the front if the front is still
  /// what the node is linked to, and otherwise continues with the node linked
  /// to the front there is now. Breaks with what the push comes to.
  pub(crate) fn publish(&self, node: Box<ListNode<T>>) -> ControlFlow<Result<(), T>, Box<ListNode<T>>> {
    let earlier = node.linked_to();
    if earlier == CLOSED {
      return ControlFlow::Break(Err(node.value));
    }
    let node = Box::into_raw(node);
    // Release: whoever takes the list sees what this sender wrote into the
    // node. Acquire: a sender that meets the mark sees what came before it.
    match self.latest.compare_exchange(earlier, node.expose_provenance(), Ordering::Release, Ordering::Acquire) {
      | Ok(_) => ControlFlow::Break(Ok(())),
      | Err(latest) => {
        // SAFETY: `into_raw` gave the node up just above, and the
        // compare-and-set that failed told nobody its address.
        let mut node = unsafe { Box::from_raw(node) };
        node.link = latest;
        ControlFlow::Continue(node)
      },
    }
  }

  /// Takes every value off the list, which is empty then. A closed list stays
  /// closed and gives none (Pekko's `systemDrain`).
  pub(crate) fn take(&self) -> LatestFirst<T> {
    // Release: whoever finds the list empty sees what the taker wrote before, such as that
    // the values are on their way into its buffer. Without it, loom's `a_look_meets_a_take`,
    // `a_look_meets_a_splice` and `a_close_meets_a_lend` fail (`own_queue`).
    // Acquire: the nodes are read next. loom does not watch the nodes, so no model of
    // `own_queue` fails without it.
    let taken = self.latest.fetch_update(Ordering::AcqRel, Ordering::Acquire, |latest| is_node(latest).then_some(NONE));
    // SAFETY: the compare-and-set took the nodes off the list, so nobody else
    // reaches them, and it acquired what their senders wrote.
    LatestFirst(unsafe { Chain::at(taken.unwrap_or(NONE)) })
  }

  /// Closes the list for good and takes what it held.
  pub(crate) fn close(&self) -> LatestFirst<T> {
    let latest = self.latest.swap(CLOSED, Ordering::AcqRel);
    // SAFETY: as for `take`.
    LatestFirst(unsafe { Chain::at(if is_node(latest) { latest } else { NONE }) })
  }

  /// Puts `rest`, which was taken off this list or belongs in front of it,
  /// ahead of the values that are there. The caller is the only one that takes
  /// from the list meanwhile.
  ///
  /// # Errors
  ///
  /// Hands `rest` back once the list is closed, with what it took off the list
  /// meanwhile behind it.
  pub(crate) fn put_back(&self, rest: EarliestFirst<T>) -> Result<(), EarliestFirst<T>> {
    let mut rest = rest;
    loop {
      match self.publish_rest(self.gather(rest)) {
        | ControlFlow::Break(outcome) => return outcome,
        | ControlFlow::Continue(refused) => rest = refused,
      }
    }
  }

  /// The first step of a put-back: takes what has come since, and puts it
  /// behind `rest`.
  pub(crate) fn gather(&self, rest: EarliestFirst<T>) -> EarliestFirst<T> {
    self.take().reversed().reverse_prepend(rest.reversed())
  }

  /// The second step of a put-back: makes `rest` the list if that is still
  /// empty, and otherwise continues with `rest`. Breaks with what the put-back
  /// comes to.
  pub(crate) fn publish_rest(
    &self,
    rest: EarliestFirst<T>,
  ) -> ControlFlow<Result<(), EarliestFirst<T>>, EarliestFirst<T>> {
    let front = rest.reversed().0.into_first();
    match self.latest.compare_exchange(NONE, front, Ordering::Release, Ordering::Acquire) {
      | Ok(_) => ControlFlow::Break(Ok(())),
      | Err(latest) => {
        // SAFETY: `into_first` gave the nodes up just above, and the
        // compare-and-set that failed told nobody their address.
        let rest = LatestFirst(unsafe { Chain::at(front) }).reversed();
        if latest == CLOSED {
          ControlFlow::Break(Err(rest))
        } else {
          ControlFlow::Continue(rest)
        }
      },
    }
  }

  /// Returns the address of the latest node, [`NONE`] or [`CLOSED`].
  pub(crate) fn front(&self) -> usize {
    self.latest.load(Ordering::Acquire)
  }

  /// Returns whether a value is on the list.
  pub(crate) fn holds_value(&self) -> bool {
    is_node(self.front())
  }

  /// Returns whether the list is closed.
  pub(crate) fn is_closed(&self) -> bool {
    self.front() == CLOSED
  }
}

impl<T: Send> Drop for AtomicList<T> {
  fn drop(&mut self) {
    drop(self.close());
  }
}

fn is_node(front: usize) -> bool {
  front != NONE && front != CLOSED
}
