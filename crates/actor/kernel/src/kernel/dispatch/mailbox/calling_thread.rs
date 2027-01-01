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

//! The attachment of a mailbox to a calling-thread dispatcher, the admission of its
//! senders, and the start of its actor.

use core::{hint, mem};

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::{
  dispatch::{
    mailbox::{own_queue::MailboxQueue, Mailbox, MailboxCell, StartMark},
    pool::{LazyDispatcherExecutor, PoolAttachment},
  },
  sync::Arc,
};

impl<C: MailboxCell> Mailbox<C> {
  /// The mailbox, attached to its calling-thread `dispatcher`. Its runs stay on
  /// the thread that reserves them.
  pub(crate) fn with_calling_thread(mut self, dispatcher: &Arc<LazyDispatcherExecutor>) -> Self {
    self.attachment = Some(PoolAttachment::calling_thread(dispatcher));
    self
  }

  /// Returns the calling-thread dispatcher this mailbox is attached to.
  pub(crate) fn calling_thread_dispatcher(&self) -> Option<Arc<LazyDispatcherExecutor>> {
    self.attachment.as_ref().filter(|_| self.pool_slot.is_none()).and_then(PoolAttachment::dispatcher)
  }

  /// Runs `work` inside calling-thread enqueue admission, waiting while another
  /// thread is gathering suspended queues in [`resume`](Self::resume), while
  /// allowing same-thread reentrant sends both from the resuming context and
  /// from an already-admitted sender context.
  pub(super) fn with_calling_enqueue_admission<R>(&self, work: impl FnOnce() -> R) -> R {
    // The guard below leaves the same queue that it entered.
    let _in_use = self.hold_queue();
    let context = self.queue.calling_context_key();
    if self.queue.is_calling_context_admitted(context) {
      let _guard = CallingEnqueueGuard::enter(&self.calling_enqueues, &self.queue, context);
      return work();
    }
    loop {
      let owner = self.resume_owner.load(Ordering::Acquire);
      if owner != usize::MAX && owner != context {
        hint::spin_loop();
        continue;
      }
      let guard = CallingEnqueueGuard::enter(&self.calling_enqueues, &self.queue, context);
      let owner = self.resume_owner.load(Ordering::SeqCst);
      if owner != usize::MAX && owner != context {
        drop(guard);
        hint::spin_loop();
        continue;
      }
      return work();
    }
  }

  /// Does [`start`](Self::start) for a mailbox that runs on this thread. The actor counts as
  /// started before its first run, which this thread makes at once.
  ///
  /// `resume_owner` is held across `point()` + `attach()`, so another thread's send cannot
  /// overtake gathered startup messages before this starting thread runs them
  /// (`RepointableActorRef.scala:224-250`, `CallingThreadDispatcher.scala:183-191`,
  /// `:279-306`, #2908).
  ///
  /// `replace` then hands on what an attached actor has kept, each message with its own run on
  /// this thread (`RepointableActorRef.scala:129-131`, `:242-246`, #4033). Another thread's send
  /// waits for the lock of the start meanwhile, and no longer than
  /// `pekko.actor.unstarted-push-timeout` (`:267-290`). A wait for `resume_owner` has no limit, so
  /// this thread gives that up before.
  /// A send between the two leaves its message behind the kept ones, and so cannot overtake them.
  pub(super) fn start_on_calling_thread(mailbox: &Arc<Self>, replace: impl FnOnce()) -> bool {
    let start_guard = mailbox.hold_calling_start();
    if mailbox.point() {
      let start = UnstartOnUnwind(&mailbox.started);
      if Self::attach(mailbox).is_some() {
        return false;
      }
      mem::forget(start);
    }
    drop(start_guard);
    replace();
    true
  }

  /// Keeps the sends of other threads to a calling-thread mailbox waiting while
  /// the caller points and attaches it (`RepointableActorRef.scala:224-250`).
  /// Other mailboxes need no guard.
  pub(crate) fn hold_calling_start(&self) -> Option<ResumeGatherGuard<'_>> {
    self
      .runs_on_calling_thread()
      .then(|| ResumeGatherGuard::enter(&self.resume_owner, self.queue.calling_context_key()))
  }
}

/// Takes the mark of a start back when the start unwinds.
struct UnstartOnUnwind<'a>(&'a StartMark);

impl Drop for UnstartOnUnwind<'_> {
  fn drop(&mut self) {
    self.0.hold();
  }
}

/// Tracks one calling-thread sender inside `offer_classified` + `is_suspended`,
/// recording its context so nested reentrant sends on the same thread bypass
/// waiting on `resume_owner`.
struct CallingEnqueueGuard<'a> {
  counter: &'a AtomicUsize,
  queue: &'a MailboxQueue,
  context: usize,
}

impl<'a> CallingEnqueueGuard<'a> {
  fn enter(counter: &'a AtomicUsize, queue: &'a MailboxQueue, context: usize) -> Self {
    counter.fetch_add(1, Ordering::SeqCst);
    queue.enter_calling_admission(context);
    Self { counter, queue, context }
  }
}

impl Drop for CallingEnqueueGuard<'_> {
  fn drop(&mut self) {
    self.queue.leave_calling_admission(self.context);
    self.counter.fetch_sub(1, Ordering::Release);
  }
}

/// Announces that `owner` is gathering suspended or starting queues in
/// `Mailbox::resume` / `Mailbox::start`, giving the slot up
/// on return or unwind unless an outer guard of the same owner still holds it.
pub(crate) struct ResumeGatherGuard<'a> {
  slot: &'a AtomicUsize,
  owner: usize,
  is_nested: bool,
}

impl<'a> ResumeGatherGuard<'a> {
  pub(super) fn enter(slot: &'a AtomicUsize, owner: usize) -> Self {
    let is_nested = slot.swap(owner, Ordering::SeqCst) == owner;
    Self { slot, owner, is_nested }
  }
}

impl Drop for ResumeGatherGuard<'_> {
  fn drop(&mut self) {
    // A run handed to another context may resume the actor while the starting
    // context still holds the slot. Clear only an own entry, so that no guard
    // brings back an owner that has already left. The entry of another owner stays.
    if !self.is_nested {
      match self.slot.compare_exchange(self.owner, usize::MAX, Ordering::SeqCst, Ordering::SeqCst) {
        | Ok(_) | Err(_) => {},
      }
    }
  }
}
