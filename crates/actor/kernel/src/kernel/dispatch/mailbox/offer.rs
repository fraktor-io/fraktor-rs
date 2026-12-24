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

//! How a normal message gets on the queue of a mailbox, and what one offer of
//! it came to.

use alloc::vec::Vec;
use core::time::Duration;

use portable_atomic::Ordering;

use crate::kernel::{
  dispatch::{
    mailbox::{Mailbox, MailboxCell, MailboxGate},
    message_queue::ClassifiedEnvelope,
  },
  message::Envelope,
};

/// What one offer of a normal message came to.
pub(crate) enum Offer {
  /// The queue took the envelope.
  Accepted,
  /// The mailbox is closed; the envelope goes to dead letters.
  Closed(Envelope),
  /// The queue is full; the sender may wait for room and offer again.
  Full(Envelope),
  /// An attached actor's real queue took over after the envelope was classified.
  Repointed(Envelope),
}

// How a sender, or the run of the actor, puts normal messages on the queue.
impl<C: MailboxCell> Mailbox<C> {
  /// Puts `envelopes` ahead of every queued message, outside the gate
  /// (Pekko's `StashSupport.enqueueFirst`). Only the run of the actor calls it.
  pub(super) fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    let put_first = |envelopes| match &self.team {
      | Some(team) => team.admit(envelopes, |envelopes| self.queue.enqueue_first(envelopes)).unwrap_or_else(Err),
      | None => self.queue.enqueue_first(envelopes),
    };
    let result = self.admissions.admit(envelopes, put_first).unwrap_or_else(Err);
    // Noted once the envelopes are on the queue, so that a sender that found
    // the queue empty before does not open the routing of a router's head. The
    // run of the head, which is still going, keeps it shut until here.
    self.gate.with(MailboxGate::note_normal_enqueue);
    result
  }

  /// Puts a normal message on the queue. When a bounded queue is full and
  /// waits for room ([`MessageQueue::wait_for_room`]), the sender waits
  /// outside the gate and then offers again, until the queue takes the
  /// envelope, the mailbox closes, or the push time-out runs out.
  ///
  /// # Errors
  ///
  /// Hands the envelope back when the mailbox has a queue of its own and is
  /// closed, when the system of a balancing team has ended, or when a bounded
  /// queue is still full once its push time-out has run out. The caller sends
  /// it to dead letters.
  pub(crate) fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
    let mut spent = Duration::ZERO;
    let mut envelope = envelope;
    loop {
      match self.offer(envelope) {
        | Offer::Accepted => return Ok(()),
        | Offer::Closed(refused) => return Err(refused),
        | Offer::Repointed(again) => envelope = again,
        | Offer::Full(refused) => {
          if !self.queue.wait_for_room(&mut spent) {
            return Err(refused);
          }
          envelope = refused;
        },
      }
    }
  }

  /// Offers a normal message once: a closed mailbox turns it away, and an
  /// open one hands it to the queue, without the gate when it may.
  pub(super) fn offer(&self, envelope: Envelope) -> Offer {
    // Read before the queue classifies the envelope, so that the queue that
    // classified it is the one that takes it.
    let without_gate = self.sends_without_gate();
    let pointed_before = self.is_pointed();
    // The queue may run a function the user gave it; it runs here, before
    // the gate is taken, and a panic in it drops the envelope outside every
    // lock (invariant I16).
    let envelope = self.queue.classify(envelope);
    if without_gate {
      return self.offer_without_gate(envelope);
    }
    let status = &self.status;
    let queue = &self.queue;
    self.gate.with(|gate| {
      if status.is_closed() {
        Offer::Closed(envelope.into_envelope())
      } else if self.offers_again(pointed_before) {
        Offer::Repointed(envelope.into_envelope())
      } else {
        gate.note_normal_enqueue();
        match queue.enqueue_classified(envelope) {
          | Ok(()) => Offer::Accepted,
          | Err(refused) => Offer::Full(refused),
        }
      }
    })
  }

  /// Hands a classified message to a settled queue of the mailbox's own. The
  /// close finds it on the queue, or this sender gets it back: from the queue
  /// when that closes on its drain, and otherwise from the admissions.
  ///
  /// The queue of a balancing team takes it whether this member is open or
  /// not, for the rest of the team.
  fn offer_without_gate(&self, envelope: ClassifiedEnvelope) -> Offer {
    if let Some(team) = &self.team {
      return match team.put(envelope) {
        | Ok(()) => Offer::Accepted,
        | Err(refused) if team.has_ended() => Offer::Closed(refused),
        | Err(refused) => Offer::Full(refused),
      };
    }
    let enqueue = |envelope| self.queue.enqueue_classified(envelope);
    let enqueued =
      if self.queue.closes_on_drain() { Ok(enqueue(envelope)) } else { self.admissions.admit(envelope, enqueue) };
    match enqueued {
      | Ok(Ok(())) => Offer::Accepted,
      // The drained queue has room, so a sender told that it is full would
      // offer again for good.
      | Ok(Err(refused)) if self.status.is_closed() => Offer::Closed(refused),
      | Ok(Err(refused)) => Offer::Full(refused),
      | Err(closed) => Offer::Closed(closed.into_envelope()),
    }
  }

  /// Returns whether a normal send may skip the gate.
  pub(super) fn sends_without_gate(&self) -> bool {
    !self.routing_head.load(Ordering::Acquire) && self.unstarted.as_ref().is_none_or(|unstarted| unstarted.is_settled())
  }

  /// Returns whether an attached actor's real queue has been built.
  pub(super) fn is_pointed(&self) -> bool {
    self.unstarted.as_ref().is_none_or(|unstarted| unstarted.has_real())
  }

  /// Returns whether a send classified while `pointed_before` held offers
  /// once more, classified by the real queue built since.
  pub(super) fn offers_again(&self, pointed_before: bool) -> bool {
    !pointed_before && self.is_pointed()
  }
}
