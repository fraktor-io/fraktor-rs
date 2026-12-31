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

//! The queue that the actors of one balancing dispatcher share, and the wake
//! of an idle one of them.

use alloc::{vec, vec::Vec};
use core::{mem, ptr};

use portable_atomic::{fence, AtomicBool, Ordering};

use crate::kernel::{
  dispatch::{
    mailbox::{FinalDrain, Mailbox, MailboxCell, MailboxRun},
    message_queue::{ClassifiedEnvelope, MessageQueue},
  },
  message::Envelope,
  sync::{Arc, LockCell, Weak},
};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "balancing_team_test.rs"]
mod tests;

/// The members of a team in the order they joined.
type Members<C> = Arc<Vec<Weak<Mailbox<C>>>>;

/// The one queue of a balancing dispatcher and the mailboxes that take from
/// it.
///
/// Mirrors the `messageQueue`, the `team`, and `teamWork` of
/// `BalancingDispatcher` (`BalancingDispatcher.scala:66-124`), as
/// `specs/balancing_team.qnt` writes. The team lives as long as its system,
/// so what is queued outlasts every member. A member holds its team, and the
/// team holds its members weakly.
pub(crate) struct BalancingTeam<C> {
  queue: Arc<dyn MessageQueue>,
  attempt_teamwork: bool,
  /// Replaced as a whole when a member joins or leaves, so a walk holds the
  /// lock only to share the list.
  members: LockCell<Members<C>>,
  /// Turns senders away once the system has ended.
  ended: AtomicBool,
  /// The last drain of the queue, by [`end`](Self::end).
  final_drain: FinalDrain,
}

impl<C> BalancingTeam<C> {
  /// A team without members around `queue`. One that does not
  /// `attempt_teamwork` never wakes an idle member (`attempt-teamwork`).
  pub(crate) fn new(queue: Arc<dyn MessageQueue>, attempt_teamwork: bool, locks: &dyn LockFactory) -> Self {
    Self {
      queue,
      attempt_teamwork,
      members: LockCell::new(locks.new_lock(), "BalancingTeam::members", Arc::new(Vec::new())),
      ended: AtomicBool::new(false),
      final_drain: FinalDrain::new(),
    }
  }

  /// Returns the queue the members share.
  pub(crate) fn queue(&self) -> &Arc<dyn MessageQueue> {
    &self.queue
  }

  /// Puts `envelope` on the shared queue. The caller asks
  /// [`take_late`](Self::take_late) afterwards.
  ///
  /// # Errors
  ///
  /// Hands the envelope back when the queue is full or the system has ended.
  pub(crate) fn put(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if self.has_ended() {
      return Err(envelope.into_envelope());
    }
    self.queue.enqueue_classified(envelope)
  }

  /// Puts `envelope` back ahead of what is queued, for a member that has taken it and must not
  /// handle it. A queue that lets nothing go first takes it as a new one. The caller asks
  /// [`take_late`](Self::take_late) afterwards.
  ///
  /// # Errors
  ///
  /// Hands the envelope back when the queue is full again or the system has ended.
  pub(crate) fn put_back(&self, envelope: Envelope) -> Result<(), Envelope> {
    if self.has_ended() {
      return Err(envelope);
    }
    let refused = self.queue.enqueue_first(vec![envelope]).err().unwrap_or_default();
    refused.into_iter().try_for_each(|envelope| self.put(self.queue.classify(envelope)))
  }

  /// Returns whether the system has ended, so that the queue takes nothing.
  pub(crate) fn has_ended(&self) -> bool {
    self.ended.load(Ordering::SeqCst)
  }

  /// Takes what reached the queue after the system ended, for a sender that
  /// has just put an envelope there.
  pub(crate) fn take_late(&self) -> Vec<Envelope> {
    if self.queue.closes_on_drain() {
      return Vec::new();
    }
    self.final_drain.take_late(&*self.queue)
  }

  /// Ends the team with its system and returns what is still queued.
  ///
  /// Pekko leaves the queue to the garbage collector. Here an envelope may
  /// hold its sender, whose mailbox holds the team, so the queue is emptied to
  /// open that cycle. The caller drops the envelopes outside every lock.
  ///
  /// It waits for no sender inside the queue, because a queue of the user may
  /// drive the system to its end from its `enqueue`, and the sender is then
  /// the caller itself (#2528).
  pub(crate) fn end(&self) -> Vec<Envelope> {
    self.ended.store(true, Ordering::SeqCst);
    let left = self.final_drain.run(&*self.queue);
    self.queue.wake_waiting_senders();
    left
  }

  /// Adds `member` (`register`, `BalancingDispatcher.scala:95-98`).
  pub(crate) fn join(&self, member: &Arc<Mailbox<C>>) {
    let member = Arc::downgrade(member);
    let replaced = self.members.with(|members| {
      let mut joined = Vec::clone(members);
      joined.push(member);
      mem::replace(members, Arc::new(joined))
    });
    drop(replaced);
  }

  /// Removes `member`, when it is one (`unregister`,
  /// `BalancingDispatcher.scala:100-104`). The caller wakes another member
  /// with [`reserve_idle`](Self::reserve_idle) afterwards.
  pub(crate) fn leave(&self, member: &Mailbox<C>) {
    let replaced = self.members.with(|members| {
      let left = members.iter().filter(|other| !ptr::eq(other.as_ptr(), member)).cloned().collect();
      mem::replace(members, Arc::new(left))
    });
    drop(replaced);
  }
}

impl<C: MailboxCell> BalancingTeam<C> {
  /// Reserves the first member, in the order they joined, that can run, and
  /// returns its run for the caller to hand over (`teamWork`,
  /// `BalancingDispatcher.scala:111-124`).
  ///
  /// Which member that is, is no promise: Pekko's order is that of identity
  /// hashes (`Helpers.scala:59-71`).
  ///
  /// Before each member it looks whether a message is left and whether the
  /// executor has a thread for it, and gives up when not. The run that ends on
  /// a busy thread then looks at the queue itself.
  pub(crate) fn reserve_idle(&self, is_at_full_throttle: impl Fn() -> bool) -> Option<MailboxRun<C>> {
    if !self.attempt_teamwork {
      return None;
    }
    let members = self.members.with(|members| Arc::clone(members));
    // One order for what the caller has done before (its message, or the bit
    // it no longer holds) and the bits read below, against a run that clears
    // its bit and then reads the queue (`Mailbox::can_be_scheduled`).
    fence(Ordering::SeqCst);
    for member in members.iter() {
      if !self.queue.has_messages() || is_at_full_throttle() {
        return None;
      }
      let Some(member) = member.upgrade() else {
        continue;
      };
      if let Some(run) = Mailbox::try_schedule_after_fence(&member) {
        return Some(run);
      }
    }
    None
  }
}
