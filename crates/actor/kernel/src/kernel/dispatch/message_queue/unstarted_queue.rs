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

//! The queue of an attached actor before its guardian builds the real one.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::mem;
use core::time::Duration;

use fraktor_actor_port::execution_host;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::PanicPayload;
use portable_atomic::{fence, AtomicBool, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::UnstartedPushTimeout;
use crate::kernel::dispatch::mailbox::Refused;
use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::CustomQueue;
use crate::kernel::dispatch::message_queue::CustomQueueUse;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::message_queue::UnstartedOffer;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::{catch_unwind, effective_context_id, ignore_unwind};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, LockCell, ReentrantCell, SetOnce, SpinLockFactory};

#[cfg(test)]
#[path = "unstarted_queue_test.rs"]
mod tests;

/// Returns whether senders can wait here for the start of an actor.
pub(crate) fn host_can_block() -> bool {
  let host = execution_host();
  effective_context_id(None).is_some() && host.new_wait_signal().is_some() && host.wait_time().is_some()
}

/// The queue of an actor that `attachChild` created, until its guardian
/// takes the `Supervise` and builds the queue the actor's mailbox type
/// names (Pekko's `UnstartedCell`, `RepointableActorRef.scala:192-305`).
///
/// Until then it keeps what is sent, in order, in a queue without bound,
/// as `UnstartedCell` does. [`build`](Self::build) calls the factory in the
/// guardian's turn, as `newCell` does inside `point`
/// (`RepointableActorRef.scala:112-121`). [`move_kept`](Self::move_kept) comes behind the
/// start of the actor and sends the kept envelopes on to the built queue, one at a time,
/// before it takes over (`UnstartedCell.replaceWith`, `:129-131`, `:242-246`).
///
/// On execution hosts that name contexts and can block, the move runs under a
/// re-entrant lock ([`ReentrantCell`]) matching Pekko's `UnstartedCell.lock`
/// (`RepointableActorRef.scala:214,224-250,267-290`): re-entrant sends from
/// inside a custom queue enter immediately and keep arrival order, while
/// concurrent threads wait up to `push_timeout` (turning away to dead letters
/// on timeout). The report of a send that fails during the move runs under that
/// lock as well, before the next envelope is forwarded. On non-blocking (`no_std`)
/// hosts no lock is held across the real queue or a report; concurrent sends buffer
/// in `late` and drain in batches outside every lock.
/// [`drain`](MessageQueue::drain) never waits on `move_lock`.
pub(crate) struct UnstartedQueue {
  buffer: UnboundedQueue,
  late: LockCell<DropOneByOne<VecDeque<Envelope>>>,
  move_lock: ReentrantCell<()>,
  source: QueueSource,
  /// The real queue when others take from it too (a balancing team).
  team_queue: Option<Arc<dyn MessageQueue>>,
  /// Whether the execution host supports context-aware blocking waits.
  can_block: bool,
  real: SetOnce<Arc<dyn MessageQueue>>,
  /// Set while a non-blocking move is running (`!host_can_block()`).
  moving: AtomicBool,
  /// Set once `move_kept` finished and sends may go straight to `real`.
  settled: AtomicBool,
  /// Set by `drain` when `!shares_real`, so neither senders nor a late
  /// `move_kept` forward into an already-drained queue.
  closed: AtomicBool,
  failed: AtomicBool,
  push_timeout: Duration,
}

impl UnstartedQueue {
  /// A queue that waits to build its real queue with `build`, which may
  /// throw when it calls a queue factory of the user's.
  pub(crate) fn new(build: Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>, locks: &dyn LockFactory) -> Self {
    Self::with_real(QueueSource::Kernel(build), None, locks)
  }

  /// A queue that waits for `custom`, which the user's mailbox type makes for the actor.
  pub(crate) fn custom(custom: Arc<CustomQueue>, locks: &dyn LockFactory) -> Self {
    Self::with_real(QueueSource::Custom(custom), None, locks)
  }

  /// A queue that waits to hand over to `team_queue`, the queue the actor
  /// shares with its balancing team. What it kept is all it ever drains.
  pub(crate) fn shared(team_queue: Arc<dyn MessageQueue>, locks: &dyn LockFactory) -> Self {
    let shared = Arc::clone(&team_queue);
    Self::with_real(QueueSource::Kernel(Box::new(move || Arc::clone(&shared))), Some(team_queue), locks)
  }

  fn with_real(source: QueueSource, team_queue: Option<Arc<dyn MessageQueue>>, locks: &dyn LockFactory) -> Self {
    Self {
      buffer: UnboundedQueue::new(locks),
      late: LockCell::new(locks.new_lock(), "UnstartedQueue::late", DropOneByOne(VecDeque::new())),
      move_lock: ReentrantCell::by_name(locks.new_lock(), "UnstartedQueue::move_lock", ()),
      source,
      team_queue,
      can_block: host_can_block(),
      real: SetOnce::new(),
      moving: AtomicBool::new(false),
      settled: AtomicBool::new(false),
      closed: AtomicBool::new(false),
      failed: AtomicBool::new(false),
      push_timeout: UnstartedPushTimeout::defaults().duration(),
    }
  }

  /// Sets how long a sender waits for the re-entrant lock while the guardian
  /// moves the kept messages (`pekko.actor.unstarted-push-timeout`,
  /// `RepointableActorRef.scala:222, 268`).
  pub(crate) fn with_push_timeout(mut self, timeout: Duration) -> Self {
    self.push_timeout = timeout;
    self
  }

  /// Returns the lock that senders wait for while the guardian hands on what was kept, and
  /// for how long they do, or `None` on a host that cannot block.
  pub(crate) fn start_lock(&self) -> Option<(&ReentrantCell<()>, Duration)> {
    self.can_block.then_some((&self.move_lock, self.push_timeout))
  }

  /// Returns whether the real queue was built. An envelope classified
  /// before it was is classified again by the real queue.
  pub(crate) fn has_real(&self) -> bool {
    self.real.get().is_some()
  }

  /// Returns the real queue once it was built. Until it has taken over, this is all that a
  /// run may look at: what is still kept here waits for the end of the start, as the mailbox
  /// of Pekko's new cell does not know what is in the `UnstartedCell`.
  pub(crate) fn real_queue(&self) -> Option<&dyn MessageQueue> {
    self.real.get().map(|real| real.as_ref())
  }

  /// Returns whether the real queue has taken over and the move of what was
  /// kept has ended.
  pub(crate) fn is_settled(&self) -> bool {
    self.settled.load(Ordering::Acquire)
  }

  /// Returns how many envelopes wait here for [`move_kept`](Self::move_kept).
  pub(crate) fn number_kept(&self) -> usize {
    self.buffer.number_of_messages() + self.late.with(|late| late.len())
  }

  /// Returns whether the factory threw when the guardian built the queue.
  pub(crate) fn has_failed(&self) -> bool {
    self.failed.load(Ordering::Acquire)
  }

  /// Builds the real queue with the factory. A factory that throws leaves a
  /// queue without bound and hands back what it threw, for the actor's `Create` to
  /// raise, as `initWithFailure` gives the cell an `UnboundedMailbox`
  /// (`dungeon/Dispatch.scala:117-125`). `owner` is the actor, which the factory gets
  /// (`Dispatcher.scala:123-124`). Does nothing when the queue is there already.
  ///
  /// Senders go on to leave their messages here until [`move_kept`](Self::move_kept)
  /// has ended.
  pub(crate) fn build(&self, owner: &ActorRef) -> Option<PanicPayload> {
    if self.has_real() {
      return None;
    }
    let (real, failure) = match catch_unwind(|| self.source.make(owner)) {
      | Ok(queue) => (queue, None),
      | Err(payload) => {
        self.failed.store(true, Ordering::Release);
        (Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>), Some(payload))
      },
    };
    drop(self.real.set(Box::new(real)));
    failure
  }

  fn shares_real(&self) -> bool {
    self.team_queue.is_some()
  }

  fn is_closed_for_owner(&self) -> bool {
    !self.shares_real() && self.closed.load(Ordering::Acquire)
  }

  /// Offers `envelope` while the queue has not yet settled onto `real`.
  pub(crate) fn enqueue_while_unstarted(&self, envelope: ClassifiedEnvelope, pointed_before: bool) -> UnstartedOffer {
    if self.is_settled() {
      return Self::after_settled(envelope, pointed_before);
    }
    if self.can_block {
      self.enqueue_blocking(envelope, pointed_before)
    } else {
      self.enqueue_non_blocking(envelope, pointed_before)
    }
  }

  fn after_settled(envelope: ClassifiedEnvelope, pointed_before: bool) -> UnstartedOffer {
    if !pointed_before {
      UnstartedOffer::Repointed(envelope.into_envelope())
    } else {
      UnstartedOffer::Settled(envelope)
    }
  }

  fn enqueue_blocking(&self, envelope: ClassifiedEnvelope, pointed_before: bool) -> UnstartedOffer {
    let Some(_entered) = self.move_lock.enter_within(self.push_timeout) else {
      return UnstartedOffer::TimedOut(envelope.into_envelope());
    };
    if self.is_closed_for_owner() {
      return UnstartedOffer::Closed(envelope.into_envelope());
    }
    if self.is_settled() {
      drop(_entered);
      return Self::after_settled(envelope, pointed_before);
    }
    match self.buffer.enqueue_classified(envelope) {
      | Ok(()) => UnstartedOffer::Accepted,
      | Err(refused) => UnstartedOffer::Closed(refused),
    }
  }

  fn enqueue_non_blocking(&self, mut envelope: ClassifiedEnvelope, pointed_before: bool) -> UnstartedOffer {
    loop {
      if self.is_settled() {
        return Self::after_settled(envelope, pointed_before);
      }
      if self.is_closed_for_owner() {
        return UnstartedOffer::Closed(envelope.into_envelope());
      }
      let attempt = if self.moving.load(Ordering::Acquire) {
        self.try_enqueue_late(envelope)
      } else {
        self.try_enqueue_buffer(envelope, pointed_before)
      };
      match attempt {
        | Ok(offer) => return offer,
        | Err(again) => envelope = again,
      }
    }
  }

  fn try_enqueue_buffer(
    &self,
    envelope: ClassifiedEnvelope,
    pointed_before: bool,
  ) -> Result<UnstartedOffer, ClassifiedEnvelope> {
    let priority = envelope.priority();
    let Err(refused) = self.buffer.enqueue_classified(envelope) else {
      return Ok(UnstartedOffer::Accepted);
    };
    // `buffer` was drained by either `drain()` or `move_non_blocking`. Read
    // `moving` before `settled`: the move sets `moving = true` before draining
    // `buffer`, and writes `settled` or `closed` before clearing `moving` with
    // `Release`.
    if self.moving.load(Ordering::Acquire) {
      return Err(ClassifiedEnvelope::new(refused, priority));
    }
    if self.is_settled() {
      return Ok(Self::after_settled(ClassifiedEnvelope::new(refused, priority), pointed_before));
    }
    Ok(UnstartedOffer::Closed(refused))
  }

  fn try_enqueue_late(&self, envelope: ClassifiedEnvelope) -> Result<UnstartedOffer, ClassifiedEnvelope> {
    let mut slot = Some(envelope);
    let outcome = self.late.with(|late| {
      if self.is_closed_for_owner() {
        return Some(UnstartedOffer::Closed(slot.take().expect("envelope").into_envelope()));
      }
      if self.is_settled() {
        return None;
      }
      late.push_back(slot.take().expect("envelope").into_envelope());
      Some(UnstartedOffer::Accepted)
    });
    outcome.ok_or_else(|| slot.expect("envelope kept on retry"))
  }

  fn is_closed_for_move(&self, mover: &Mover<'_>) -> bool {
    !self.shares_real() && (self.closed.load(Ordering::SeqCst) || (mover.mailbox_is_closed)())
  }

  /// Sends one kept envelope on to the `real` queue, as `cell.sendMessage` does
  /// (`RepointableActorRef.scala:242-243`). Whatever the send throws is reported here
  /// and ends neither the move nor the start (`actor/dungeon/Dispatch.scala:136-148,172-179`).
  /// Only the report itself can unwind, and the one of a run that `ask` asks for. It does so
  /// for an envelope that the queue has no room for as well (`Dispatcher.scala:83-87`).
  fn move_one(&self, real: &dyn MessageQueue, envelope: Envelope, mover: &mut Mover<'_>) {
    if self.is_closed_for_move(mover) {
      mover.refuse(Refused::Closed(envelope));
      return;
    }
    let sent =
      catch_unwind(|| (mover.put)(real, real.classify(envelope)).map(|()| self.take_back_after_drain(real, mover)));
    match sent {
      | Ok(Ok(late)) => {
        late.into_iter().for_each(|envelope| {
          mover.refuse(Refused::Closed(envelope));
        });
        (mover.ask)();
      },
      | Ok(Err(rejected)) => {
        if mover.refuse(Refused::Full(rejected)) {
          (mover.ask)();
        }
      },
      | Err(thrown) => {
        // The queue may hold the envelope all the same, as in `Mailbox::refuse_late`.
        ignore_unwind(|| {
          let late = self.take_back_after_drain(real, mover);
          late.into_iter().for_each(|envelope| (mover.refused)(Refused::Closed(envelope)));
        });
        (mover.failed)(thrown);
      },
    }
  }

  /// Takes back what has reached the `real` queue after the last drain of a closed mailbox.
  fn take_back_after_drain(&self, real: &dyn MessageQueue, mover: &Mover<'_>) -> DropOneByOne<Vec<Envelope>> {
    if self.shares_real() || real.closes_on_drain() {
      return DropOneByOne::default();
    }
    fence(Ordering::SeqCst);
    if !(mover.mailbox_is_drained)() {
      return DropOneByOne::default();
    }
    let late = DropOneByOne(real.drain());
    real.wake_waiting_senders();
    late
  }

  /// Sends what was kept on to the real queue, in order, before it takes over
  /// (`UnstartedCell.replaceWith`, `RepointableActorRef.scala:211-250`). Does nothing
  /// once it has, or before it was [built](Self::build).
  ///
  /// `put` and `ask` are the whole send of one envelope (`cell.sendMessage`, `:242-243`). `put`
  /// waits for room, if the queue has a time-out for that. `ask` asks for the run and reports a
  /// refusal itself, so what that report throws is no second failure of the send (#3991). The
  /// next envelope comes only behind both.
  ///
  /// Each envelope has its own outcome, which is told before the next envelope is forwarded,
  /// on a host that can block under `move_lock`
  /// (`RepointableActorRef.scala:224-250`, `actor/dungeon/Dispatch.scala:136-148,172-179`).
  /// `refused` gets an envelope that the queue rejected or that came to a closed mailbox.
  /// `failed` gets what the send threw: `MessageQueue::classify`, `put`, or `refused`.
  ///
  /// When `failed` or `ask` unwinds, the move ends there, as `replaceWith` leaves its loop. The real
  /// queue takes over all the same (`:247-249`), and the envelopes behind the failed one are
  /// dropped. Nobody gets them in Pekko either.
  ///
  /// # Errors
  ///
  /// Returns what `failed` or `ask` threw.
  pub(crate) fn move_kept(
    &self,
    mailbox_is_closed: impl Fn() -> bool,
    mailbox_is_drained: impl Fn() -> bool,
    put: impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
    ask: impl Fn(),
    mut refused: impl FnMut(Refused),
    mut failed: impl FnMut(PanicPayload),
  ) -> Result<(), PanicPayload> {
    let Some(real) = self.real_queue().filter(|_| !self.is_settled()) else {
      return Ok(());
    };
    // A close meanwhile leaves the queue here until the move has reported everything,
    // so that nothing is lost with it and it goes outside `move_lock`.
    let _in_use = self.source.enter();
    let mut mover = Mover {
      mailbox_is_closed: &mailbox_is_closed,
      mailbox_is_drained: &mailbox_is_drained,
      put: &put,
      ask: &ask,
      refused: &mut refused,
      failed: &mut failed,
    };
    let moved =
      if self.can_block { self.move_blocking(real, &mut mover) } else { self.move_non_blocking(real, &mut mover) };
    moved.map_err(|BrokenMove { thrown, left }| {
      drop(left);
      thrown
    })
  }

  /// Lets the real queue take over and drops what was kept, for a start whose earlier send has
  /// thrown. `replaceWith` leaves its loop then, and its `finally` swaps the cell in all the
  /// same, so nobody gets what waits behind (`RepointableActorRef.scala:224-250`, #3991).
  pub(crate) fn drop_kept(&self, mailbox_is_closed: impl Fn() -> bool) {
    if !self.has_real() || self.is_settled() {
      return;
    }
    let left = {
      let _entered = self.can_block.then(|| self.move_lock.enter());
      self.moving.store(true, Ordering::SeqCst);
      fence(Ordering::SeqCst);
      let mut left = DropOneByOne(self.buffer.drain());
      left.extend(self.take_late(!self.shares_real() && mailbox_is_closed(), true));
      left
    };
    drop(left);
  }

  /// Lets the real queue take over at once when nothing is kept here and `publish` marks the
  /// actor as started, and returns whether it has. Both are one step under `move_lock`, so
  /// whoever sends meanwhile finds either the start still to come or its end
  /// (`UnstartedCell.replaceWith`, `RepointableActorRef.scala:224-250`).
  ///
  /// Otherwise nothing has changed, and [`move_kept`](Self::move_kept) is to come. That is always
  /// so on a host that cannot block, before the queue was [built](Self::build), and once the
  /// mailbox has closed.
  pub(crate) fn settle_if_nothing_kept(
    &self,
    mailbox_is_closed: impl Fn() -> bool,
    publish: impl FnOnce() -> bool,
  ) -> bool {
    if !self.can_block || !self.has_real() {
      return false;
    }
    let _entered = self.move_lock.enter();
    fence(Ordering::SeqCst);
    let is_closed = !self.shares_real() && (self.closed.load(Ordering::SeqCst) || mailbox_is_closed());
    if is_closed || self.buffer.has_messages() || !publish() {
      return false;
    }
    self.settled.store(true, Ordering::Release);
    true
  }

  fn move_blocking(&self, real: &dyn MessageQueue, mover: &mut Mover<'_>) -> Result<(), BrokenMove> {
    let _entered = self.move_lock.enter();
    fence(Ordering::SeqCst);
    let moved = catch_unwind(|| {
      while let Some(envelope) = self.buffer.dequeue() {
        self.move_one(real, envelope, mover);
      }
    });
    let moved = moved.map_err(|thrown| BrokenMove { thrown, left: DropOneByOne(self.buffer.drain()) });
    self.take_over(self.is_closed_for_move(mover));
    moved
  }

  fn move_non_blocking(&self, real: &dyn MessageQueue, mover: &mut Mover<'_>) -> Result<(), BrokenMove> {
    self.moving.store(true, Ordering::SeqCst);
    fence(Ordering::SeqCst);
    let mut batch = DropOneByOne(VecDeque::from(self.buffer.drain()));
    let moved = catch_unwind(|| loop {
      while let Some(envelope) = batch.pop_front() {
        self.move_one(real, envelope, mover);
      }
      batch = self.take_late(self.is_closed_for_move(mover), false);
      if batch.is_empty() {
        break;
      }
    });
    moved.map_err(|thrown| {
      let late = self.take_late(self.is_closed_for_move(mover), true);
      BrokenMove { thrown, left: DropOneByOne(batch.into_iter().chain(late).collect()) }
    })
  }

  /// Takes what has come during a move that holds no lock. When that is nothing, or the move
  /// `is_broken_off`, the real queue takes over in the same step, so nothing comes to `late`
  /// behind it. `closed_before` says whether the mailbox had closed by then.
  fn take_late(&self, closed_before: bool, is_broken_off: bool) -> DropOneByOne<VecDeque<Envelope>> {
    self.late.with(|late| {
      let is_closed = closed_before || self.is_closed_for_owner();
      if is_closed {
        self.closed.store(true, Ordering::Release);
      }
      if is_broken_off || late.is_empty() {
        self.take_over(is_closed);
      }
      mem::take(late)
    })
  }

  /// Lets the real queue take over, or closes this one with its mailbox, as the `finally` of
  /// `replaceWith` swaps the cell in (`RepointableActorRef.scala:247-249`).
  fn take_over(&self, is_closed: bool) {
    if is_closed {
      self.closed.store(true, Ordering::Release);
    } else {
      self.settled.store(true, Ordering::Release);
    }
    self.moving.store(false, Ordering::Release);
  }

  fn current(&self) -> &dyn MessageQueue {
    match self.real.get() {
      | Some(real) => real.as_ref(),
      | None => &self.buffer,
    }
  }

  /// Returns the real queue once it has taken over, as Pekko's `underlying` is
  /// the real cell after `swapCell` (`RepointableActorRef.scala:70`,
  /// `:247-249`). It then holds every message, and a look needs no other lock.
  ///
  /// Nothing is kept here any more by then, and nothing comes back. The move
  /// sets `settled` once `buffer` and `late` are empty, inside `move_lock` or
  /// the lock of `late`, and a sender reads `settled` inside the same lock
  /// before it keeps an envelope. On a host that cannot block, `buffer` is
  /// closed since the move began.
  ///
  /// Ask this before `real`: an envelope may still move there between a look at
  /// `real` and the end of the move.
  fn taken_over(&self) -> Option<&dyn MessageQueue> {
    self.is_settled().then(|| self.current())
  }
}

impl MessageQueue for UnstartedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.current().classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    match self.enqueue_while_unstarted(envelope, self.has_real()) {
      | UnstartedOffer::Accepted => Ok(()),
      | UnstartedOffer::Closed(refused) | UnstartedOffer::TimedOut(refused) => Err(refused),
      | UnstartedOffer::Repointed(again) => self.current().enqueue(again),
      | UnstartedOffer::Settled(classified) => self.current().enqueue_classified(classified),
    }
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    self.current().wait_for_room(spent)
  }

  fn wake_waiting_senders(&self) {
    self.current().wake_waiting_senders();
  }

  /// The first run of a team member takes what its teammates have left, and not what this
  /// queue keeps for the end of the start (`RepointableActorRef.scala:224-250`, #3932).
  fn dequeue(&self) -> Option<Envelope> {
    self.team_queue.as_deref().unwrap_or_else(|| self.current()).dequeue()
  }

  fn has_messages(&self) -> bool {
    if let Some(real) = self.taken_over() {
      return real.has_messages();
    }
    let in_real = self.real.get().is_some_and(|real| real.has_messages());
    in_real || self.buffer.has_messages() || self.late.with(|late| !late.is_empty())
  }

  fn has_own_messages(&self) -> bool {
    if let Some(real) = self.taken_over() {
      return real.has_own_messages();
    }
    let in_real = self.real.get().is_some_and(|real| real.has_own_messages());
    in_real || self.buffer.has_messages() || self.late.with(|late| !late.is_empty())
  }

  fn gather_other_threads(&self) {
    self.current().gather_other_threads();
  }

  fn calling_context_key(&self) -> usize {
    self.current().calling_context_key()
  }

  fn is_calling_context_admitted(&self, context: usize) -> bool {
    self.current().is_calling_context_admitted(context)
  }

  fn enter_calling_admission(&self, context: usize) {
    self.current().enter_calling_admission(context);
  }

  fn leave_calling_admission(&self, context: usize) {
    self.current().leave_calling_admission(context);
  }

  fn number_of_messages(&self) -> usize {
    if let Some(real) = self.taken_over() {
      return real.number_of_messages();
    }
    let in_real = self.real.get().map_or(0, |real| real.number_of_messages());
    in_real + self.number_kept()
  }

  /// Drains without waiting for `move_lock`: what has already reached `real`
  /// comes first, followed by what still waits in `buffer` and `late`.
  /// Leaves the queue of a balancing team to the rest of the team.
  fn drain(&self) -> Vec<Envelope> {
    if !self.shares_real() {
      self.closed.store(true, Ordering::SeqCst);
      fence(Ordering::SeqCst);
    }
    let mut drained =
      if self.shares_real() { Vec::new() } else { self.real.get().map_or_else(Vec::new, |real| real.drain()) };
    drained.extend(self.buffer.drain());
    drained.extend(self.late.with(|late| late.drain(..).collect::<Vec<_>>()));
    drained
  }

  fn closes_on_drain(&self) -> bool {
    self.current().closes_on_drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    if self.is_closed_for_owner() {
      return Err(envelopes);
    }
    self.current().enqueue_first(envelopes)
  }
}

/// Where an [`UnstartedQueue`] gets its real queue from.
enum QueueSource {
  /// A queue that knows no actor.
  Kernel(Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>),
  /// The queue that the user's mailbox type makes for the actor.
  Custom(Arc<CustomQueue>),
}

impl QueueSource {
  fn make(&self, owner: &ActorRef) -> Arc<dyn MessageQueue> {
    match self {
      | Self::Kernel(make) => make(),
      | Self::Custom(custom) => {
        custom.make(owner);
        Arc::from(Box::new(Arc::clone(custom)) as Box<dyn MessageQueue>)
      },
    }
  }

  /// Keeps a queue of the user's until the returned use ends.
  fn enter(&self) -> Option<CustomQueueUse<'_>> {
    match self {
      | Self::Kernel(_) => None,
      | Self::Custom(custom) => custom.enter(),
    }
  }
}

/// What the caller of a move lends it for the send of each envelope.
struct Mover<'a> {
  mailbox_is_closed: &'a dyn Fn() -> bool,
  mailbox_is_drained: &'a dyn Fn() -> bool,
  put: &'a dyn Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
  ask: &'a dyn Fn(),
  refused: &'a mut dyn FnMut(Refused),
  failed: &'a mut dyn FnMut(PanicPayload),
}

impl Mover<'_> {
  /// Tells that nobody takes the envelope of `refused`, and why. Pekko tells the dead letters inside the `try` of the
  /// send (`actor/dungeon/Dispatch.scala:172-179`), so a panic there is a failed send too.
  /// Returns whether the send has not failed.
  fn refuse(&mut self, refused: Refused) -> bool {
    let told = catch_unwind(|| (self.refused)(refused));
    let is_told = told.is_ok();
    if let Err(thrown) = told {
      (self.failed)(thrown);
    }
    is_told
  }
}

/// A move that ended at the report of a failed send.
struct BrokenMove {
  thrown: PanicPayload,
  /// The envelopes behind the failed one, which are dropped outside every lock.
  left: DropOneByOne<Vec<Envelope>>,
}
