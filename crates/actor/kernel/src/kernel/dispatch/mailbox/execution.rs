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

mod actor_queue;
mod task;

use alloc::{boxed::Box, vec::Vec};
use core::mem;

use super::{
  own_queue::{MailboxQueue, Seat},
  CellSlot, CloseDrain, Mailbox, MailboxCell, Next, ProcessingGuard,
};
use crate::kernel::dispatch::{message_queue::MessageQueue, SystemMessage, Throughput};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host;
use crate::kernel::message::Envelope;
use crate::kernel::sync::atomic_list::EarliestFirst;

#[cfg(test)]
#[path = "execution_test.rs"]
mod tests;

impl<C: MailboxCell> Mailbox<C> {
  /// Closes the mailbox without holding any lock or waiting for senders inside
  /// a custom queue, and returns what it held: the normal messages (of a
  /// balancing team, only those kept until the actor starts), the system
  /// messages in order, and the parked cell if it was in its slot. The caller
  /// routes or drops them. Closing a closed mailbox returns empty.
  ///
  /// If draining, unregistering, or detaching panics, the mailbox still gives up
  /// its executor link and custom queue. The panic goes on to the caller.
  ///
  /// The actor has ended from here on ([`has_ended`](Self::has_ended)). So its own
  /// run calls this before it tells the watchers (`FaultHandling.scala:261`), and so
  /// does whoever gives up its creation or start and reports that. An end that
  /// tells nobody [cuts the actor off](Self::cut_off).
  pub(crate) fn close(&self) -> CloseDrain<C> {
    let drain = self.close_slot_by(CellSlot::close);
    // Somebody else may have closed the mailbox before.
    self.cell.end_run();
    drain
  }

  /// Closes the mailbox as [`close`](Self::close) does, while a run may have the
  /// actor. Pekko has no such close. The run goes on to its end and may still enter a
  /// frame of the actor, so the actor lives until the run lets go of it (#3870).
  pub(crate) fn cut_off(&self) -> CloseDrain<C> {
    self.close_slot_by(CellSlot::cut_off)
  }

  fn close_slot_by(&self, close_slot: impl FnOnce(&CellSlot<Seat<C>>) -> Option<Box<Seat<C>>>) -> CloseDrain<C> {
    // A member leaves its team before it closes, as `unregister` does
    // (`BalancingDispatcher.scala:100-104`).
    if let Some(team) = &self.team {
      team.leave(self);
    }
    // `become_closed` atomically picks the single closer (`Mailbox.scala:199-211`).
    // The cell slot closes next, atomically and without waiting. The system messages
    // close after it (`Mailbox.scala:354-368`), so a watcher that is told of the end
    // because its `Watch` came too late finds that the actor has ended, as after
    // `becomeClosed` (`AbstractDispatcher.scala:279-284`, `dungeon/Dispatch.scala:71`).
    // Then the queue drains without waiting for any sender inside a custom queue.
    if !self.status.become_closed() {
      return CloseDrain::empty();
    }
    // No later close comes this far, so an unwind has to detach as well.
    let detach = DetachOnUnwind(self);
    let mut cell = close_slot(&self.cell);
    let system = self.system.close();
    let lent = self.lent.close();
    let messages = DropOneByOne(if self.has_team() {
      // A member that stops in a run before the end of its start leaves what it keeps to that,
      // which sends it on to the rest of the team (`RepointableActorRef.scala:242-243`).
      let is_left_to_start = cell.is_none() && !self.is_settled();
      let kept = self.unstarted.as_ref().filter(|_| !is_left_to_start);
      kept.map_or_else(Vec::new, |unstarted| unstarted.drain())
    } else {
      match &self.queue {
        | MailboxQueue::Own(own) => own.close(cell.as_mut().and_then(|seat| seat.take_consumer()).or(lent)),
        | MailboxQueue::Shared { queue, .. } => self.final_drain.run(&**queue),
      }
    });
    // The run goes after the closed bit is up, so a sender that leaves
    // one later finds the mailbox closed and takes it back.
    self.give_run_up();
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
    self.observer.unregister();
    self.leave_executor();
    let drain =
      CloseDrain { messages, system: DropOneByOne(system.reversed().collect()), cell, queue: self.release_queue() };
    mem::forget(detach);
    drain
  }

  /// Ends the use of the executor by the closed mailbox
  /// (`MessageDispatcher.detach`, `AbstractDispatcher.scala:201-206`), and gives
  /// up what it kept of it, so that it no longer holds the system.
  fn leave_executor(&self) {
    // Out of the mailbox first, so that it goes even if the release unwinds.
    let link = self.link.close();
    if let Some(attachment) = &self.attachment {
      attachment.release(self.executor().as_ref().and_then(|executor| executor.pool()));
    }
    drop(link);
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
  /// Pekko (`Mailbox.scala:305-318`), as they are when the closed route breaks off, while any newer messages that arrived on
  /// the list stay for the next run.
  ///
  /// What has come before the end of the start is not for this run
  /// ([`take_system_messages`](Self::take_system_messages)).
  ///
  /// The mailbox has the consumer of its own queue meanwhile. So when one of the messages
  /// stops the actor, the close drains the buffer too, in the order of the queue, as
  /// `cleanUp` does inside the actor's own run (`FaultHandling.scala:250-265`,
  /// `AbstractDispatcher.scala:279-284`).
  pub(crate) fn process_all_system_messages(&self, seat: &mut Seat<C>, env: &mut C::Env<'_>) {
    let mut batch = self.take_system_messages();
    if batch.is_empty() {
      return;
    }
    let lending = LendingRun::new(self, seat);
    let cell = &mut **lending.seat;
    while !self.status.is_closed() {
      let Some(message) = batch.next() else { break };
      cell.system_invoke(env, self, message);
      if batch.is_empty() && !self.status.is_closed() {
        batch = self.take_system_messages();
      }
    }
    for message in batch {
      if cell.route_closed_system_message(env, self, message).is_break() {
        break;
      }
    }
  }

  /// Takes the system messages that wait for a run. Until the actor counts as started that is
  /// `Create` alone. The others are in the `UnstartedCell` in Pekko, and the start hands each of
  /// them on with a run of its own (`RepointableActorRef.scala:129-131`, `:227-240`, #4033).
  ///
  /// A start that begins to do so meanwhile finds this run under way. The end of the run then
  /// finds the actor started, and the messages on the list.
  fn take_system_messages(&self) -> EarliestFirst<SystemMessage> {
    let mut waiting = self.system.take().reversed();
    if waiting.is_empty() || self.is_started() {
      return waiting;
    }
    let create = match waiting.next() {
      | Some(create @ SystemMessage::Create { .. }) => EarliestFirst::one(create),
      | Some(other) => {
        waiting = waiting.reverse_prepend(EarliestFirst::one(other).reversed());
        EarliestFirst::default()
      },
      | None => EarliestFirst::default(),
    };
    if waiting.is_empty() {
      return create;
    }
    // A mailbox that has closed meanwhile takes none back, and the caller routes them all.
    self.system.put_back(waiting).err().unwrap_or_default().reverse_prepend(create.reversed())
  }

  /// Hands normal messages to the actor, up to the throughput (or `budget`
  /// when one is given) and the deadline, and handles the system messages
  /// that arrive after each one (Pekko's `processMailbox`). A message after
  /// which the actor yields ends the run there. Returns how many messages it
  /// took.
  ///
  /// `is_started` tells whether the run found the actor started before it looked at the
  /// system messages. If not, a message for the actor [goes behind](Self::take_behind_system_messages)
  /// the system messages of the start.
  pub(crate) fn process_mailbox(
    &self,
    seat: &mut Seat<C>,
    env: &mut C::Env<'_>,
    budget: Option<Throughput>,
    is_started: bool,
  ) -> usize {
    let mut left = budget.unwrap_or(self.limits.throughput()).messages();
    let deadline = self.limits.deadline_from_now();
    let mut delivered = 0;
    while self.status.should_process_message() {
      let mut taken = self.queue.dequeue(seat.consumer_mut());
      if !is_started {
        taken = taken.and_then(|envelope| self.take_behind_system_messages(seat, env, envelope));
      }
      let Some(envelope) = taken else { break };
      let next = {
        let _processing = ProcessingGuard::enter(&self.processing);
        seat.invoke(env, self, envelope)
      };
      delivered += 1;
      self.process_all_system_messages(seat, env);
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

  /// Handles the system messages that wait ahead of `envelope`, which a run of a member of a
  /// balancing team has taken before the member counts as started. Returns the envelope for the
  /// actor to handle, or gives it [back to the team](Self::leave_to_team) when the actor has
  /// stopped or is suspended.
  ///
  /// The start puts what the actor has kept on the queue behind the system messages of that
  /// time, as `replaceWith` does (`RepointableActorRef.scala:224-250`). The run may have looked
  /// at the system messages before both came. Whoever finds the envelope finds these system
  /// messages too, so one look behind the `dequeue` is enough (#3932).
  ///
  /// A message for a teammate has not waited for this start. The actor handles it as in Pekko,
  /// which looks at the system messages behind each message (`Mailbox.scala:262-301`).
  fn take_behind_system_messages(
    &self,
    seat: &mut Seat<C>,
    env: &mut C::Env<'_>,
    envelope: Envelope,
  ) -> Option<Envelope> {
    if !self.has_system_messages() || !seat.is_addressed_by(&envelope) {
      return Some(envelope);
    }
    let mut held = Some(envelope);
    execution_host::settle_unwind(
      || self.process_all_system_messages(seat, env),
      || execution_host::ignore_unwind(|| held.take().into_iter().for_each(|envelope| self.leave_to_team(envelope))),
    );
    let envelope = held?;
    if self.status.should_process_message() {
      return Some(envelope);
    }
    self.leave_to_team(envelope);
    None
  }
}

// A run that handles system messages and has lent its consumer to the mailbox. It takes
// the consumer back at the end, also when a handler unwinds.
struct LendingRun<'a, C: MailboxCell> {
  mailbox: &'a Mailbox<C>,
  seat: &'a mut Seat<C>,
}

impl<'a, C: MailboxCell> LendingRun<'a, C> {
  fn new(mailbox: &'a Mailbox<C>, seat: &'a mut Seat<C>) -> Self {
    mailbox.lend_consumer(seat);
    Self { mailbox, seat }
  }
}

impl<C: MailboxCell> Drop for LendingRun<'_, C> {
  fn drop(&mut self) {
    self.mailbox.take_consumer_back(self.seat);
  }
}

// Takes a mailbox off its executor and off a queue of the user's when its close unwinds, as the `finally` of
// Pekko's `MessageDispatcher.detach` does (`AbstractDispatcher.scala:201-206`).
// A second panic here would abort, so it is dropped in favor of the first.
struct DetachOnUnwind<'a, C: MailboxCell>(&'a Mailbox<C>);

impl<C: MailboxCell> Drop for DetachOnUnwind<'_, C> {
  fn drop(&mut self) {
    execution_host::ignore_unwind(|| self.0.leave_executor());
    execution_host::ignore_unwind(|| drop(self.0.release_queue()));
  }
}
