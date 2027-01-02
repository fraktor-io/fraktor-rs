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

//! What a mailbox turned away, and the routes that take it to dead letters.

use alloc::format;
use alloc::vec::Vec;

use crate::kernel::{
  actor::actor_ref::ActorRef,
  dispatch::{
    mailbox::{Mailbox, MailboxCell},
    SystemMessage,
  },
  drop_one_by_one::DropOneByOne,
  execution_host,
  message::Envelope,
  user_value::UserValue,
};

/// Why a mailbox turned a message away, which decides what becomes of a `DeadLetter`
/// ([`RejectedEnvelopeRoute`](fraktor_actor_domain::dispatch::mailbox::RejectedEnvelopeRoute)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
  /// The actor has stopped. Pekko gives the message to the mailbox of the dead letters
  /// (`dispatch/Mailboxes.scala:69-72`, `dispatch/Mailbox.scala:422-428`).
  Closed,
  /// The mailbox is open and has no room (`dispatch/Mailbox.scala:436-450`), or the sender waited too
  /// long for the start of the actor (`actor/RepointableActorRef.scala:281-288`).
  Full,
}

/// The route of one envelope that a mailbox turned away.
pub(crate) type RefusedRoute = dyn Fn(Envelope, Refusal) + Send + Sync;

/// One or more envelopes turned away by a mailbox: either the sender's own
/// envelope, or every envelope that reached a non-closing queue after its
/// close drained it.
pub(crate) enum Refused {
  /// A single envelope turned away by a closed mailbox, without allocating a vector.
  Closed(Envelope),
  /// A single envelope that an open mailbox did not take ([`Refusal::Full`]).
  Full(Envelope),
  /// The sender's envelope, whose sender waited for the start of the actor for longer than
  /// `pekko.actor.unstarted-push-timeout`. Its [`Refusal`] is that of the mailbox as it is routed.
  TimedOut(Envelope),
  /// Envelopes drained from a non-closing queue after `close()` completed,
  /// preserving logger-queue flushing semantics (#2885).
  Late(DropOneByOne<Vec<Envelope>>),
}

impl Refused {
  /// One `envelope` that was turned away because of `refusal`.
  pub(crate) const fn one(envelope: Envelope, refusal: Refusal) -> Self {
    match refusal {
      | Refusal::Closed => Self::Closed(envelope),
      | Refusal::Full => Self::Full(envelope),
    }
  }
}

// How a mailbox routes what it turned away, on the thread of the sender.
impl<C: MailboxCell> Mailbox<C> {
  /// Runs the refused route on this (the sender's) thread. The route is
  /// called through the reference the mailbox holds, so a routing clones
  /// no handle and walks no way back.
  pub(crate) fn route_refused(&self, envelope: Envelope, refusal: Refusal) {
    (self.refused_route)(envelope, refusal);
  }

  /// Returns why this mailbox turns messages away at the moment. A closed one may be full as well, and
  /// its actor takes nothing any more, so that counts first. The mailbox of a team member that has
  /// stopped is closed like any other, whatever the queue of its team does.
  pub(crate) fn refusal(&self) -> Refusal {
    if self.status.is_closed() || self.team.as_ref().is_some_and(|team| team.has_ended()) {
      Refusal::Closed
    } else {
      Refusal::Full
    }
  }

  /// Routes every refused envelope in `refused`, attaching `recipient` to each
  /// that does not name its own ([`addressed`](Self::addressed)).
  ///
  /// When `refused` carries [`Refused::Late`] envelopes drained from a
  /// non-closing queue after `close()` completed and a `late_drain_route` is
  /// installed (for [`LoggerQueue`](super::message_queue::LoggerQueue)), those
  /// envelopes are flushed through the logger fallback instead of dead letters
  /// (`LoggerMailbox.scala:52-74`, #2885).
  ///
  /// A warning goes ahead of the dead letter of a [`Refused::TimedOut`] envelope, as in
  /// `UnstartedCell.sendMessage` (`RepointableActorRef.scala:282-289`). The sender never
  /// got the lock of the start, so a subscriber of the warning runs under no lock. When it fails,
  /// the sender gets that, and the envelope goes with its drop kept inside (#4178).
  pub(crate) fn route_refused_all(&self, refused: Refused, recipient: &ActorRef) {
    match refused {
      | Refused::Late(envelopes) => {
        if let Some(flush) = &self.late_drain_route {
          if !envelopes.is_empty() {
            flush(envelopes.into_inner());
          }
        } else {
          for envelope in envelopes {
            self.route_refused(envelope.or_recipient(recipient), Refusal::Closed);
          }
        }
      },
      | Refused::TimedOut(envelope) => {
        let envelope = UserValue::new(envelope);
        self.warn_of_lock_timeout(&envelope, recipient);
        self.route_refused(envelope.into_inner().or_recipient(recipient), self.refusal());
      },
      | Refused::Closed(envelope) => self.route_refused(envelope.or_recipient(recipient), Refusal::Closed),
      | Refused::Full(envelope) => self.route_refused(envelope.or_recipient(recipient), Refusal::Full),
    }
  }

  /// Publishes the warning of Pekko word for word. Its text has no space ahead of the class
  /// (`RepointableActorRef.scala:283-287`).
  #[cold]
  fn warn_of_lock_timeout(&self, envelope: &Envelope, recipient: &ActorRef) {
    let Some(system) = self.executor().and_then(|executor| executor.system_tables()) else {
      return;
    };
    let message_type = envelope.message().unwrapped_type_name();
    system.publish_warning(recipient, &format!("dropping message of typeclass {message_type} due to lock timeout"));
  }

  /// Returns `envelope` as the queue takes it when it is sent to `recipient`,
  /// the actor of this mailbox.
  ///
  /// The mailbox is the recipient of what is on its own queue. The queue of a
  /// balancing team holds messages for every member, and a sender to one of
  /// them may take the late message of another to dead letters, so there the
  /// envelope names its recipient. A non-closing custom queue also keeps the
  /// recipient so unwind cleanup inside [`offer`](Self::offer) can route late
  /// envelopes to dead letters without losing their recipient. Until the real
  /// queue of an attached actor [is built](Self::is_pointed), nobody knows
  /// which kind it will be, so what is sent before that names its recipient
  /// too.
  pub(crate) fn addressed(&self, envelope: Envelope, recipient: &ActorRef) -> Envelope {
    // `is_pointed` is read first: a queue built after that read finds the
    // envelope addressed, and one built before it answers for itself.
    if self.has_team() || !self.is_pointed() || !self.queue.closes_on_drain() {
      envelope.or_recipient(recipient)
    } else {
      envelope
    }
  }

  /// Drains any envelopes left on a non-closing queue after its last drain and
  /// routes them through the late-drain handler or refused route, ignoring any
  /// secondary panic during unwind cleanup.
  ///
  /// The envelopes may be those of other senders, and the refused route drops
  /// one without a recipient, so [`addressed`](Self::addressed) names it on
  /// every envelope that can reach a non-closing queue.
  pub(super) fn route_late_unwound(&self) {
    execution_host::ignore_unwind(|| {
      let envelopes = self.take_late();
      if envelopes.is_empty() {
        return;
      }
      if let Some(flush) = &self.late_drain_route {
        flush(envelopes.into_inner());
      } else {
        for envelope in envelopes {
          self.route_refused(envelope, Refusal::Closed);
        }
      }
    });
  }

  /// Runs `body`, which calls the queue for `recipient`, the actor of this
  /// mailbox. When the queue unwinds, what is [late](Self::refuse_late) goes
  /// to dead letters before the panic goes on.
  pub(crate) fn refuse_late_on_unwind<R>(&self, recipient: &ActorRef, body: impl FnOnce() -> R) -> R {
    execution_host::settle_unwind(body, || self.refuse_late(recipient))
  }

  /// Takes what lies on the queue after its last drain to dead letters, for a
  /// sender whose call into the queue unwound: the queue may hold its envelope
  /// all the same, and no later sender gets that far. Before the last drain
  /// this does nothing. A second panic of the queue is ignored.
  pub(crate) fn refuse_late(&self, recipient: &ActorRef) {
    execution_host::ignore_unwind(|| self.route_refused_all(Refused::Late(self.take_late()), recipient));
  }

  /// Runs the refused system-message route on this (the sender's) thread when
  /// the mailbox is closed.
  pub(crate) fn route_refused_system(&self, message: SystemMessage, recipient: ActorRef) {
    if let Some(route) = &self.refused_system_route {
      route(message, recipient);
    }
  }
}
