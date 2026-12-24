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

//! Message processing loops and close/drain lifecycle for [`Mailbox`].

use alloc::vec::Vec;

use portable_atomic::{fence, Ordering};

use super::{CloseDrain, Mailbox, MailboxCell, Next, ProcessingGuard};
use crate::kernel::dispatch::{message_queue::MessageQueue, Throughput};

impl<C: MailboxCell> Mailbox<C> {
  /// Closes the mailbox without holding any lock or waiting for senders inside
  /// a custom queue, and returns what it held: the normal messages (of a
  /// balancing team, only those kept until the actor starts), the system
  /// messages in order, and the parked cell if it was in its slot. The caller
  /// routes or drops them. Closing a closed mailbox returns empty.
  pub(crate) fn close(&self) -> CloseDrain<C> {
    // A member leaves its team before it closes, as `unregister` does
    // (`BalancingDispatcher.scala:100-104`).
    if let Some(team) = &self.team {
      team.leave(self);
    }
    // `become_closed` atomically picks the single closer (`Mailbox.scala:199-211`).
    // The system messages close next (`Mailbox.scala:354-368`), then the cell slot
    // closes atomically without waiting, and then the queue drains without waiting
    // for any sender inside a custom queue.
    if !self.status.become_closed() {
      return CloseDrain::empty();
    }
    let system = self.system.close();
    let cell = self.cell.close();
    let messages = if self.has_team() {
      self.unstarted.as_ref().map_or_else(Vec::new, |unstarted| unstarted.drain())
    } else {
      let mut drained = self.queue.drain();
      self.drained.store(true, Ordering::SeqCst);
      // Pair with the sender's `SeqCst` fence before reading `self.drained`
      // (`offer.rs`, `unstarted_queue.rs`) so store buffering cannot hide an
      // enqueue from `has_messages()` while hiding `drained` from the sender.
      fence(Ordering::SeqCst);
      if !self.queue.closes_on_drain() && self.queue.has_messages() {
        drained.extend(self.queue.drain());
      }
      drained
    };
    // The run goes after the closed bit is up, so a sender that leaves
    // one later finds the mailbox closed and takes it back.
    if self.waiting.take_any().is_some() {
      self.release_reservation();
    }
    // An attach that came between the leave and the close put the mailbox
    // back into the team.
    if let Some(team) = &self.team {
      team.leave(self);
    }
    // Each sender that waits for room in the drained queue finds the
    // mailbox closed.
    if !self.has_team() {
      self.queue.wake_waiting_senders();
    }
    self.detach_from_pool();
    CloseDrain { messages, system: system.reversed().collect(), cell }
  }

  /// Detaches the closed mailbox from its dispatcher (`MessageDispatcher.detach`).
  fn detach_from_pool(&self) {
    self.observer.unregister();
    if let Some(attachment) = &self.attachment {
      attachment.release(self.executor().as_ref().and_then(|executor| executor.pool()));
    }
  }

  /// Handles every waiting system message (Pekko's
  /// `processAllSystemMessages`, `Mailbox.scala:303-347`). The run takes the
  /// whole list at once into a local batch and handles its messages in the
  /// order they came. Messages sent meanwhile wait on the list and form the
  /// next batch, which the run takes before the next normal message.
  ///
  /// When the mailbox closes meanwhile, the close hands over what the list
  /// holds, and the run then hands the rest of its batch to the cell's closed
  /// route, one message at a time and in order, instead of invoking it. If a
  /// call unwinds, the remaining messages in the local batch are dropped as in
  /// Pekko (`Mailbox.scala:305-318`), while any newer messages that arrived on
  /// the list stay for the next run.
  pub(crate) fn process_all_system_messages(&self, cell: &mut C, env: &mut C::Env<'_>) {
    let mut batch = self.system.take().reversed();
    while !self.status.is_closed() {
      let Some(message) = batch.next() else { break };
      cell.system_invoke(env, self, message);
      if batch.is_empty() && !self.status.is_closed() {
        batch = self.system.take().reversed();
      }
    }
    for message in batch {
      cell.route_closed_system_message(env, self, message);
    }
  }

  /// Hands normal messages to the actor, up to the throughput (or `budget`
  /// when one is given) and the deadline, and handles the system messages
  /// that arrive after each one (Pekko's `processMailbox`). A message after
  /// which the actor yields ends the run there. Returns how many messages it
  /// took.
  pub(crate) fn process_mailbox(&self, cell: &mut C, env: &mut C::Env<'_>, budget: Option<Throughput>) -> usize {
    let mut left = budget.unwrap_or(self.limits.throughput()).messages();
    let deadline = self.limits.deadline_from_now();
    let mut delivered = 0;
    while self.status.should_process_message() {
      let Some(envelope) = self.queue.dequeue() else { break };
      let next = {
        let _processing = ProcessingGuard::enter(&self.processing);
        cell.invoke(env, self, envelope)
      };
      delivered += 1;
      self.process_all_system_messages(cell, env);
      if next == Next::Yield {
        break;
      }
      let before_deadline = match deadline {
        | None => true,
        | Some((at, clock)) => clock.monotonic() < at,
      };
      if left > 1 && before_deadline {
        left -= 1;
      } else {
        break;
      }
    }
    delivered
  }
}
