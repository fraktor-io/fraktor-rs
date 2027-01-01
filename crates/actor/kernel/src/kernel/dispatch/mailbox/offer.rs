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

use portable_atomic::{fence, Ordering};

use crate::kernel::{
  dispatch::{
    mailbox::{own_queue::MailboxQueue, Mailbox, MailboxCell, MailboxRun, Refusal, Refused},
    message_queue::{ClassifiedEnvelope, UnstartedOffer},
    pool::SecondRefusal,
  },
  drop_one_by_one::DropOneByOne,
  message::Envelope,
  sync::Arc,
};

#[cfg(test)]
#[path = "offer_test.rs"]
mod tests;

/// What one offer of a normal message came to.
pub(crate) enum Offer {
  /// The queue took the envelope.
  Accepted,
  /// The mailbox is closed; the envelope goes to dead letters.
  Closed(Envelope),
  /// The start of the actor kept the sender waiting for too long
  /// ([`Refused::TimedOut`]).
  TimedOut(Envelope),
  /// A concurrent close drained a non-closing queue before this enqueue
  /// completed; the sender drained the late envelopes for dead letters.
  LateDrained(DropOneByOne<Vec<Envelope>>),
  /// The queue is full; the sender may wait for room and offer again.
  Full(Envelope),
  /// An attached actor's real queue took over after the envelope was classified.
  Repointed(Envelope),
}

// How a sender, or the run of the actor, puts normal messages on the queue.
impl<C: MailboxCell> Mailbox<C> {
  /// Puts `envelopes` ahead of every queued message without holding any
  /// mailbox lock (Pekko's `StashSupport.enqueueFirst`). Only the run of the
  /// actor calls it.
  pub(super) fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    let _in_use = self.hold_queue();
    if let Some(team) = &self.team {
      if team.has_ended() {
        return Err(envelopes);
      }
      let result = self.with_late_cleanup(true, || self.queue.enqueue_first(envelopes));
      self.routing.note_enqueue();
      return Self::with_late(result, self.take_late());
    }
    let closes_on_drain = self.queue.closes_on_drain();
    if !closes_on_drain && self.status.is_closed() {
      return Err(envelopes);
    }
    let result = self.with_late_cleanup(!closes_on_drain, || self.queue.enqueue_first(envelopes));
    // Noted once the envelopes are on the queue, so that a sender that found
    // the queue empty before does not open the routing of a router's head.
    self.routing.note_enqueue();
    if closes_on_drain {
      return result;
    }
    Self::with_late(result, self.take_late())
  }

  /// Gives `envelope`, which the run of this member has taken and must not handle, back to the
  /// balancing team, and wakes an idle member for it. Whoever looked at the queue meanwhile,
  /// as the end of the start does, did not see it there.
  ///
  /// The thread of this run is one that the executor counts as busy, but the run ends without
  /// another look at the queue. So an executor at full throttle gets the idle member as well.
  pub(super) fn leave_to_team(&self, envelope: Envelope) {
    let Some(team) = &self.team else {
      return self.route_refused(envelope, self.refusal());
    };
    let refused = self.with_late_cleanup(true, || team.put_back(envelope)).err();
    self.routing.note_enqueue();
    refused.into_iter().for_each(|envelope| self.route_refused(envelope, self.refusal()));
    self.take_late().into_iter().for_each(|envelope| self.route_refused(envelope, Refusal::Closed));
    team.reserve_idle(|| false).and_then(MailboxRun::hand_over);
  }

  /// Takes what lies on the queue after its last drain
  /// ([`FinalDrain::take_late`](super::FinalDrain::take_late)).
  pub(super) fn take_late(&self) -> DropOneByOne<Vec<Envelope>> {
    DropOneByOne(match &self.team {
      | Some(team) => team.take_late(),
      | None if self.queue.closes_on_drain() => Vec::new(),
      | None => match &self.queue {
        | MailboxQueue::Own(_) => Vec::new(),
        | MailboxQueue::Shared { queue, .. } => self.final_drain.take_late(&**queue),
      },
    })
  }

  /// Adds the envelopes that came `late` to what a front insertion got back.
  fn with_late(result: Result<(), Vec<Envelope>>, mut late: DropOneByOne<Vec<Envelope>>) -> Result<(), Vec<Envelope>> {
    if late.is_empty() {
      return result;
    }
    late.extend(result.err().into_iter().flatten());
    Err(late.into_inner())
  }

  /// Puts `envelope` on the queue if nothing of the user's runs on the way: the
  /// queue is [plain](Self::with_plain_queue), no interceptor looks on, and
  /// neither the start of the actor nor the head of a router keeps
  /// messages back. Such a push cannot throw, so the sender makes it without the
  /// failure catcher that stands for the `catch` around every send of Pekko
  /// (`actor/dungeon/Dispatch.scala:172-179`).
  ///
  /// Returns whether the mailbox may need a run, which
  /// [`dispatch_pushed`](Self::dispatch_pushed) makes. If not, the run that has
  /// the scheduled bit already finds the envelope.
  ///
  /// # Errors
  ///
  /// Hands the envelope back when one of these does not hold, or when the
  /// queue has closed. [`send`](Self::send) then does all of it.
  pub(crate) fn push_plainly(&self, envelope: Envelope) -> Result<bool, Envelope> {
    let is_plain = self.queue.is_plain()
      && !self.observer.is_bound()
      && self.routing.is_open()
      && self.started.is_over()
      && self.is_settled();
    if !is_plain {
      return Err(envelope);
    }
    self.queue.enqueue(envelope)?;
    // The fence of `try_schedule`, between the push and what this reads.
    fence(Ordering::SeqCst);
    Ok(!self.status.is_scheduled())
  }

  /// Hands a run to the dispatcher when this call wins the scheduled bit, after
  /// [`push_plainly`](Self::push_plainly) and its fence.
  ///
  /// Returns a refusal when [`send`](Self::send) returns one.
  pub(crate) fn dispatch_pushed(mailbox: &Arc<Self>) -> Option<SecondRefusal> {
    Self::try_schedule_after_fence(mailbox).and_then(MailboxRun::hand_over)
  }

  /// Puts a normal message on the queue. When a bounded queue is full and
  /// waits for room ([`MessageQueue::wait_for_room`]), the sender waits and
  /// offers again, until the queue takes the envelope, the mailbox closes, or
  /// the push time-out runs out.
  ///
  /// # Errors
  ///
  /// Hands back the refused envelope (or any late envelopes drained from a
  /// non-closing queue after a concurrent close) when the mailbox is closed,
  /// when the system of a balancing team has ended, or when a bounded queue is
  /// still full once its push time-out has run out. The caller sends every
  /// returned envelope to dead letters.
  pub(crate) fn enqueue(&self, envelope: Envelope) -> Result<(), Refused> {
    self.put(envelope, |_| false).map(drop)
  }

  /// Does what [`enqueue`](Self::enqueue) does, and asks `leave` whether the run of the message
  /// is left to the start of the actor, which it then returns ([`offer`](Self::offer)).
  ///
  /// A sender waits for room between two offers, so a full queue does not keep the start from
  /// going on.
  pub(super) fn put(&self, envelope: Envelope, leave: impl Fn(&Self) -> bool) -> Result<bool, Refused> {
    let mut spent = Duration::ZERO;
    let mut envelope = envelope;
    loop {
      let (offer, is_left) = self.offer(envelope, &leave);
      match offer {
        | Offer::Accepted => return Ok(is_left),
        | Offer::Closed(refused) => return Err(Refused::Closed(refused)),
        | Offer::TimedOut(refused) => return Err(Refused::TimedOut(refused)),
        | Offer::LateDrained(late) => return Err(Refused::Late(late)),
        | Offer::Repointed(again) => envelope = again,
        | Offer::Full(refused) => {
          if self.takes_no_more() || !self.queue.wait_for_room(&mut spent) {
            return Err(Refused::one(refused, self.refusal()));
          }
          envelope = refused;
        },
      }
    }
  }

  /// Returns whether room on a full queue is of no use to a sender any more: the mailbox has
  /// closed, or the system of its balancing team has ended.
  pub(super) fn takes_no_more(&self) -> bool {
    self.team.as_ref().map_or_else(|| self.status.is_closed(), |team| team.has_ended())
  }

  /// Puts a normal message on a calling-thread mailbox while serializing the
  /// enqueue-and-suspension observation against a concurrent `resume` gather
  /// on another thread (`CallingThreadDispatcher.scala:209-218`, `:232-243`).
  /// Classification and `wait_for_room` run outside the admission window.
  ///
  /// Returns `Ok(true)` if the mailbox was suspended when the message was
  /// accepted, or `Ok(false)` if this send is live and should dispatch.
  pub(super) fn enqueue_calling_thread(mailbox: &Arc<Self>, envelope: Envelope) -> Result<bool, Refused> {
    let mut spent = Duration::ZERO;
    let mut envelope = envelope;
    loop {
      let pointed_before = mailbox.is_pointed();
      let classified = mailbox.queue.classify(envelope);
      let (outcome, suspended) = mailbox.with_calling_enqueue_admission(|| {
        let outcome = mailbox.offer_classified(classified, pointed_before);
        let suspended = mailbox.is_suspended();
        (outcome, suspended)
      });
      if mailbox.has_system_messages() {
        Self::dispatch_calling_thread(mailbox, true);
      }
      match outcome {
        | Offer::Accepted => return Ok(suspended),
        | Offer::Closed(refused) => return Err(Refused::Closed(refused)),
        | Offer::TimedOut(refused) => return Err(Refused::TimedOut(refused)),
        | Offer::LateDrained(late) => return Err(Refused::Late(late)),
        | Offer::Repointed(again) => envelope = again,
        | Offer::Full(refused) => {
          if mailbox.takes_no_more() || !mailbox.queue.wait_for_room(&mut spent) {
            return Err(Refused::one(refused, mailbox.refusal()));
          }
          envelope = refused;
        },
      }
    }
  }

  /// Offers a normal message once: a closed mailbox turns it away, and an open one hands it
  /// directly to the queue. Once the queue has it, `leave` says whether the run of it is left
  /// to the start of the actor. Both are one step of the start, and no other mailbox lock is
  /// held. A sender that waits too long for the start gets the message back as
  /// [`Offer::TimedOut`], and the queue has not seen it.
  pub(super) fn offer(&self, envelope: Envelope, leave: impl Fn(&Self) -> bool) -> (Offer, bool) {
    // Read before the queue classifies the envelope, so that the queue that
    // classified it is the one that takes it.
    let pointed_before = self.is_pointed();
    // The queue may run a function the user gave it; it runs here, outside
    // every lock (invariant I16).
    let classified = self.queue.classify(envelope);
    let step = self.at_start(classified, |classified| {
      let offer = self.offer_classified(classified, pointed_before);
      let is_left = matches!(offer, Offer::Accepted) && leave(self);
      (offer, is_left)
    });
    step.unwrap_or_else(|waited| (Offer::TimedOut(waited.into_envelope()), false))
  }

  fn offer_classified(&self, envelope: ClassifiedEnvelope, pointed_before: bool) -> Offer {
    if self.routing.is_open() {
      self.offer_classified_inside_buffering(envelope, pointed_before)
    } else {
      match self
        .routing
        .try_while_buffering(envelope, |envelope| self.offer_classified_inside_buffering(envelope, pointed_before))
      {
        | Ok(outcome) => outcome,
        | Err(envelope) => self.offer_classified_inside_buffering(envelope, pointed_before),
      }
    }
  }

  /// Hands a classified envelope to an unstarted or settled queue. Callers on
  /// a buffering router head have already registered with `self.routing`.
  pub(super) fn offer_classified_inside_buffering(&self, envelope: ClassifiedEnvelope, pointed_before: bool) -> Offer {
    if let Some(unstarted) = &self.unstarted {
      if !unstarted.is_settled() {
        if self.team.is_none() && self.status.is_closed() {
          return Offer::Closed(envelope.into_envelope());
        }
        return match unstarted.enqueue_while_unstarted(envelope, pointed_before) {
          | UnstartedOffer::Accepted => Offer::Accepted,
          | UnstartedOffer::Closed(refused) => Offer::Closed(refused),
          | UnstartedOffer::TimedOut(refused) => Offer::TimedOut(refused),
          | UnstartedOffer::Repointed(again) => Offer::Repointed(again),
          | UnstartedOffer::Settled(classified) => self.offer_settled(classified),
        };
      }
    }
    if self.offers_again(pointed_before) {
      return Offer::Repointed(envelope.into_envelope());
    }
    self.offer_settled(envelope)
  }

  /// Hands a classified message to a settled queue without any mailbox lock.
  ///
  /// A queue that closes on its drain turns late senders away by itself. For
  /// any other queue, the sender takes what came after the
  /// [last drain](super::FinalDrain) to dead letters, so `close` never waits
  /// for senders inside a custom queue.
  ///
  /// The queue of a balancing team takes messages whether this member is open
  /// or not, for the rest of the team, until the system ends.
  fn offer_settled(&self, envelope: ClassifiedEnvelope) -> Offer {
    let _in_use = self.hold_queue();
    if let Some(team) = &self.team {
      return match self.with_late_cleanup(true, || team.put(envelope)) {
        | Ok(()) => Self::accepted_unless(self.take_late()),
        | Err(refused) if team.has_ended() => Offer::Closed(refused),
        | Err(refused) => Offer::Full(refused),
      };
    }
    let closes_on_drain = self.queue.closes_on_drain();
    if !closes_on_drain && self.status.is_closed() {
      return Offer::Closed(envelope.into_envelope());
    }
    match self.with_late_cleanup(!closes_on_drain, || self.queue.enqueue_classified(envelope)) {
      | Ok(()) if closes_on_drain => Offer::Accepted,
      | Ok(()) => Self::accepted_unless(self.take_late()),
      // A drained queue has room, so a sender told that it is full would
      // offer again for good.
      | Err(refused) if self.status.is_closed() => Offer::Closed(refused),
      | Err(refused) => Offer::Full(refused),
    }
  }

  /// Runs `body` with an unwind guard that drains and routes any late-enqueued
  /// envelopes from a non-closing queue if `body` panics after `close()`
  /// completed (#2881).
  fn with_late_cleanup<R>(&self, armed: bool, body: impl FnOnce() -> R) -> R {
    struct LateEnqueueGuard<'a, C: MailboxCell> {
      mailbox: &'a Mailbox<C>,
      armed: bool,
    }

    impl<C: MailboxCell> Drop for LateEnqueueGuard<'_, C> {
      fn drop(&mut self) {
        if self.armed {
          self.mailbox.route_late_unwound();
        }
      }
    }

    let mut guard = LateEnqueueGuard { mailbox: self, armed };
    let result = body();
    guard.armed = false;
    result
  }

  /// The queue took the envelope, unless something came `late`.
  fn accepted_unless(late: DropOneByOne<Vec<Envelope>>) -> Offer {
    if late.is_empty() {
      Offer::Accepted
    } else {
      Offer::LateDrained(late)
    }
  }

  /// Returns whether the queue of this mailbox takes what is sent, and no message waits for
  /// the end of the start of an attached actor any more.
  pub(crate) fn is_settled(&self) -> bool {
    self.unstarted.as_ref().is_none_or(|unstarted| unstarted.is_settled())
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
