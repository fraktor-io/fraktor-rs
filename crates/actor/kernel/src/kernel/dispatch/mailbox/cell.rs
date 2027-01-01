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

//! What a mailbox runs: the actor's side of a run, and how the mailbox lends it.

use alloc::{boxed::Box, vec::Vec};
use core::ops::ControlFlow;

use crate::kernel::dispatch::mailbox::own_queue::Seat;
use crate::kernel::dispatch::mailbox::AcquireCell;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::Next;
use crate::kernel::dispatch::mailbox::Refusal;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::execution_host;
use crate::kernel::message::Envelope;

/// The actor that a mailbox holds and a run hands messages to.
///
/// Mirrors the two entry points of `org.apache.pekko.actor.ActorCell` that
/// `Mailbox.run` calls: `invoke` and `systemInvoke`. A run takes the cell out
/// of its mailbox, calls these outside every lock, and puts the cell back.
/// The cell changes the mailbox
/// through the `&Mailbox` it is given: it suspends and resumes it, and closes
/// it when the actor stops.
///
/// A run lends the cell what it needs to handle a message, as `env`: the
/// executor of the actor system, while one lock still guards it (design of
/// #234, section 11.11.2).
pub(crate) trait MailboxCell: Send + Sized + 'static {
  /// What a run lends the cell while it handles messages.
  type Env<'a>: ?Sized;

  /// Handles one normal message and says whether the run may take the next.
  fn invoke(&mut self, env: &mut Self::Env<'_>, mailbox: &Mailbox<Self>, envelope: Envelope) -> Next;

  /// Handles one system message.
  fn system_invoke(&mut self, env: &mut Self::Env<'_>, mailbox: &Mailbox<Self>, message: SystemMessage);

  /// Returns whether `envelope` is for this actor. Only the queue of a balancing team holds
  /// messages for others too.
  fn is_addressed_by(&self, _envelope: &Envelope) -> bool {
    true
  }

  /// Takes one system message that a drain had already acquired when a
  /// call it was handling closed the mailbox. The drain hands the
  /// acquired tail over only after that call has returned, so the close
  /// clean-up has already routed what the queue still held. A cell with
  /// nowhere to route such a message drops it.
  ///
  /// A break ends the drain, and the rest of the tail is lost.
  fn route_closed_system_message(
    &mut self,
    _env: &mut Self::Env<'_>,
    _mailbox: &Mailbox<Self>,
    message: SystemMessage,
  ) -> ControlFlow<()> {
    drop(message);
    ControlFlow::Continue(())
  }

  /// Takes to dead letters what a run had taken off its mailbox's queue and not handled
  /// when somebody else closed the mailbox.
  fn route_closed_messages(&mut self, mailbox: &Mailbox<Self>, rest: Vec<Envelope>) {
    rest.into_iter().for_each(|envelope| mailbox.route_refused(envelope, Refusal::Closed));
  }
}

impl<C: MailboxCell> Mailbox<C> {
  /// Acquires the actor cell for a run atomically without a lock,
  /// distinguishing a closed mailbox from an invariant I1 collision.
  pub(crate) fn acquire_cell_for_run(&self) -> AcquireCell<Seat<C>> {
    if self.status.is_closed() {
      return AcquireCell::Closed;
    }
    self.cell.acquire()
  }

  /// Puts the actor into its slot for the first time, before anybody else
  /// knows the mailbox, or drops it if the mailbox has closed.
  pub(crate) fn install_cell(&self, cell: C) {
    self.put_back_cell(Box::new(Seat::new(cell, self.queue.take_consumer())));
  }

  /// Returns the actor cell to its atomic slot. If the mailbox closed while
  /// the cell was out, leaves the slot closed, takes what is left in the buffer
  /// to dead letters, and hands the cell back so the caller drops it.
  pub(crate) fn release_cell(&self, cell: Box<Seat<C>>) -> Option<Box<Seat<C>>> {
    let mut seat = self.cell.release(cell)?;
    self.route_rest(&mut seat);
    Some(seat)
  }

  /// Takes what is left in the buffer beside the actor of a closed mailbox to dead
  /// letters. The close drained the lists alone, because the actor was out: in a run, or
  /// with somebody who borrowed it (`Mailbox.scala:354-370`).
  pub(super) fn route_rest(&self, seat: &mut Seat<C>) {
    let rest = seat.take_consumer().map(|consumer| consumer.into_rest()).unwrap_or_default();
    if !rest.is_empty() {
      execution_host::ignore_unwind(|| seat.route_closed_messages(self, rest));
    }
  }

  /// Lends the consumer in `seat` to the mailbox, where a close finds it. A mailbox that
  /// has closed already leaves it in the seat.
  pub(super) fn lend_consumer(&self, seat: &mut Seat<C>) {
    if let Some(unlent) = seat.take_consumer().and_then(|consumer| self.lent.release(consumer)) {
      seat.put_consumer(unlent);
    }
  }

  /// Takes the consumer back, unless a close has it.
  pub(super) fn take_consumer_back(&self, seat: &mut Seat<C>) {
    if let AcquireCell::Acquired(consumer) = self.lent.acquire() {
      seat.put_consumer(consumer);
    }
  }

  /// Returns whether the actor is in its slot.
  pub(crate) fn has_cell(&self) -> bool {
    self.cell.has_cell()
  }

  /// Puts the actor back after a run, or drops it if the mailbox has closed.
  pub(crate) fn put_back_cell(&self, cell: Box<Seat<C>>) {
    drop(self.release_cell(cell));
  }
}
