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
use crate::kernel::execution_host::{catch_unwind, effective_context_id, ignore_unwind, resume_panic};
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
/// as `UnstartedCell` does. [`build_and_move`](Self::build_and_move) calls
/// the factory in the guardian's turn, as `newCell` does inside `point`
/// (`RepointableActorRef.scala:112-121`), and moves the kept envelopes into
/// the built queue before it takes over (`UnstartedCell.replaceWith`).
///
/// On execution hosts that name contexts and can block, the move runs under a
/// re-entrant lock ([`ReentrantCell`]) matching Pekko's `UnstartedCell.lock`
/// (`RepointableActorRef.scala:214,224-250,267-290`): re-entrant sends from
/// inside a custom queue enter immediately and keep arrival order, while
/// concurrent threads wait up to `push_timeout` (turning away to dead letters
/// on timeout). On non-blocking (`no_std`) hosts no lock is held across the
/// real queue; concurrent sends buffer in `late` and drain in batches outside
/// every lock. [`drain`](MessageQueue::drain) never waits on `move_lock`.
pub(crate) struct UnstartedQueue {
  buffer: UnboundedQueue,
  late: LockCell<VecDeque<Envelope>>,
  move_lock: ReentrantCell<()>,
  source: QueueSource,
  /// The real queue when others take from it too (a balancing team).
  team_queue: Option<Arc<dyn MessageQueue>>,
  /// Whether the execution host supports context-aware blocking waits.
  can_block: bool,
  real: SetOnce<Arc<dyn MessageQueue>>,
  /// Set while a non-blocking move is running (`!host_can_block()`).
  moving: AtomicBool,
  /// Set once `build_and_move` finished and sends may go straight to `real`.
  settled: AtomicBool,
  /// Set by `drain` when `!shares_real`, so neither senders nor a late
  /// `build_and_move` forward into an already-drained queue.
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
      late: LockCell::new(locks.new_lock(), "UnstartedQueue::late", VecDeque::new()),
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

  /// Returns whether the real queue has taken over and the move of what was
  /// kept has ended.
  pub(crate) fn is_settled(&self) -> bool {
    self.settled.load(Ordering::Acquire)
  }

  /// Returns whether the factory threw when the guardian built the queue.
  pub(crate) fn has_failed(&self) -> bool {
    self.failed.load(Ordering::Acquire)
  }

  /// Builds the real queue with the factory. A factory that throws leaves a
  /// queue without bound and hands back what it threw, as `initWithFailure`
  /// gives the cell an `UnboundedMailbox` (`dungeon/Dispatch.scala:117-125`).
  fn build(&self, owner: &ActorRef) -> (Arc<dyn MessageQueue>, Option<PanicPayload>) {
    match catch_unwind(|| self.source.make(owner)) {
      | Ok(queue) => (queue, None),
      | Err(payload) => {
        self.failed.store(true, Ordering::Release);
        (Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>), Some(payload))
      },
    }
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

  fn move_one(
    &self,
    real: &Arc<dyn MessageQueue>,
    envelope: Envelope,
    mailbox_is_closed: &impl Fn() -> bool,
    mailbox_is_drained: &impl Fn() -> bool,
    put: &impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
    outcomes: &mut MoveOutcomes,
  ) {
    if !self.shares_real() && (self.closed.load(Ordering::SeqCst) || mailbox_is_closed()) {
      outcomes.refuse(envelope);
      return;
    }
    let classified = match catch_unwind(|| real.classify(envelope)) {
      | Ok(classified) => classified,
      | Err(payload) => {
        // Matches Pekko's `UnstartedCell.replaceWith` calling
        // `cell.sendMessage` (`RepointableActorRef.scala:242-246`), which
        // catches non-fatal send exceptions via `handleException`
        // (`actor/dungeon/Dispatch.scala:136-148,172-179`) without aborting
        // the remaining startup move; surface the caught payload outside
        // `move_lock`.
        outcomes.0.push(MoveOutcome::ClassifyFailed(payload));
        return;
      },
    };
    match put(real.as_ref(), classified) {
      | Ok(()) => {
        if !self.shares_real() && !real.closes_on_drain() {
          fence(Ordering::SeqCst);
          if mailbox_is_drained() {
            outcomes.refuse_all(real.drain());
            real.wake_waiting_senders();
          }
        }
      },
      | Err(rejected) => outcomes.0.push(MoveOutcome::Refused(Refused::Full(rejected))),
    }
  }

  /// Builds the real queue and moves what was kept into it, in order, before
  /// it takes over (`UnstartedCell.replaceWith`,
  /// `RepointableActorRef.scala:211-250`). Does nothing once the real queue
  /// has taken over. `owner` is the actor, which the queue factory gets
  /// (`Dispatcher.scala:123-124`).
  ///
  /// Calls `refused` outside `move_lock` for each envelope rejected or closed,
  /// and calls `classify_failed` outside `move_lock` for each panic caught
  /// from `MessageQueue::classify` during the move
  /// (`RepointableActorRef.scala:242-246`,
  /// `actor/dungeon/Dispatch.scala:136-148,172-179`). The calls come in the
  /// order in which the envelopes were forwarded, as each send of Pekko reports
  /// its own outcome before the next one.
  ///
  /// When `put` or one of these calls panics, every other outcome is still
  /// reported before the first panic goes on.
  ///
  /// Returns what the factory threw, for the actor's `Create` to raise.
  pub(crate) fn build_and_move(
    &self,
    owner: &ActorRef,
    mailbox_is_closed: impl Fn() -> bool,
    mailbox_is_drained: impl Fn() -> bool,
    put: impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
    mut refused: impl FnMut(Refused),
    mut classify_failed: impl FnMut(PanicPayload),
  ) -> Option<PanicPayload> {
    if self.has_real() {
      return None;
    }
    let (real, failure) = self.build(owner);
    // A close meanwhile leaves the queue here until the move has reported everything,
    // so that nothing is lost with it and it goes outside `move_lock`.
    let _in_use = self.source.enter();
    let mut outcomes = MoveOutcomes::default();
    let moved = catch_unwind(|| {
      if self.can_block {
        self.move_blocking(&real, &mailbox_is_closed, &mailbox_is_drained, &put, &mut outcomes);
      } else {
        self.move_non_blocking(&real, &mailbox_is_closed, &mailbox_is_drained, &put, &mut outcomes);
      }
    });
    let reported = outcomes.report(&mut refused, &mut classify_failed);
    match (moved, reported) {
      | (Ok(()), Ok(())) => failure,
      | (Err(first), Err(later)) => {
        ignore_unwind(|| drop(later));
        resume_panic(first)
      },
      | (Err(payload), Ok(())) | (Ok(()), Err(payload)) => resume_panic(payload),
    }
  }

  fn move_blocking(
    &self,
    real: &Arc<dyn MessageQueue>,
    mailbox_is_closed: &impl Fn() -> bool,
    mailbox_is_drained: &impl Fn() -> bool,
    put: &impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
    outcomes: &mut MoveOutcomes,
  ) {
    let _entered = self.move_lock.enter();
    drop(self.real.set(Box::new(Arc::clone(real))));
    fence(Ordering::SeqCst);
    let mut guard = MoveFinishGuard {
      queue: self,
      mailbox_is_closed,
      outcomes,
      batch: VecDeque::new(),
      non_blocking: false,
      completed: false,
    };
    loop {
      if !self.shares_real() && (self.closed.load(Ordering::SeqCst) || mailbox_is_closed()) {
        self.closed.store(true, Ordering::Release);
        guard.outcomes.refuse_all(self.buffer.drain());
        guard.completed = true;
        break;
      }
      let Some(envelope) = self.buffer.dequeue() else {
        if !self.shares_real() && (self.closed.load(Ordering::SeqCst) || mailbox_is_closed()) {
          self.closed.store(true, Ordering::Release);
          guard.outcomes.refuse_all(self.buffer.drain());
        } else {
          self.settled.store(true, Ordering::Release);
        }
        guard.completed = true;
        break;
      };
      self.move_one(real, envelope, mailbox_is_closed, mailbox_is_drained, put, guard.outcomes);
    }
  }

  fn move_non_blocking(
    &self,
    real: &Arc<dyn MessageQueue>,
    mailbox_is_closed: &impl Fn() -> bool,
    mailbox_is_drained: &impl Fn() -> bool,
    put: &impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
    outcomes: &mut MoveOutcomes,
  ) {
    drop(self.real.set(Box::new(Arc::clone(real))));
    self.moving.store(true, Ordering::SeqCst);
    fence(Ordering::SeqCst);
    let batch = VecDeque::from(self.buffer.drain());
    let mut guard =
      MoveFinishGuard { queue: self, mailbox_is_closed, outcomes, batch, non_blocking: true, completed: false };
    loop {
      while let Some(envelope) = guard.batch.pop_front() {
        self.move_one(real, envelope, mailbox_is_closed, mailbox_is_drained, put, guard.outcomes);
      }
      let closed_before = !self.shares_real() && (self.closed.load(Ordering::SeqCst) || mailbox_is_closed());
      let (next_batch, closed_late) = self.late.with(|late| {
        if closed_before || (!self.shares_real() && self.closed.load(Ordering::SeqCst)) {
          let drained = mem::take(late);
          self.closed.store(true, Ordering::Release);
          self.moving.store(false, Ordering::Release);
          guard.completed = true;
          return (VecDeque::new(), drained);
        }
        if late.is_empty() {
          self.settled.store(true, Ordering::Release);
          self.moving.store(false, Ordering::Release);
          guard.completed = true;
          return (VecDeque::new(), VecDeque::new());
        }
        (mem::take(late), VecDeque::new())
      });
      guard.outcomes.refuse_all(closed_late);
      guard.batch = next_batch;
      if guard.batch.is_empty() {
        break;
      }
    }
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
    self.current().has_own_messages() || !self.late.with(|late| late.is_empty())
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
    in_real + self.buffer.number_of_messages() + self.late.with(|late| late.len())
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

/// What the move of an [`UnstartedQueue`] has to report about one envelope.
enum MoveOutcome {
  Refused(Refused),
  ClassifyFailed(PanicPayload),
}

/// The outcomes of a move in the order of the forwarded envelopes, kept so that
/// they are reported outside `move_lock`.
#[derive(Default)]
struct MoveOutcomes(Vec<MoveOutcome>);

impl MoveOutcomes {
  /// The mailbox has closed before it took `envelope`.
  fn refuse(&mut self, envelope: Envelope) {
    self.0.push(MoveOutcome::Refused(Refused::Closed(envelope)));
  }

  fn refuse_all(&mut self, envelopes: impl IntoIterator<Item = Envelope>) {
    envelopes.into_iter().for_each(|envelope| self.refuse(envelope));
  }

  /// Reports every outcome in order, also after a report that panics, and hands
  /// back the first of these panics.
  fn report(
    self,
    refused: &mut impl FnMut(Refused),
    classify_failed: &mut impl FnMut(PanicPayload),
  ) -> Result<(), PanicPayload> {
    let mut result = Ok(());
    for outcome in self.0 {
      let reported = catch_unwind(|| match outcome {
        | MoveOutcome::Refused(envelope) => refused(envelope),
        | MoveOutcome::ClassifyFailed(payload) => classify_failed(payload),
      });
      match reported {
        | Err(later) if result.is_err() => ignore_unwind(|| drop(later)),
        | Err(first) => result = Err(first),
        | Ok(()) => {},
      }
    }
    result
  }
}

/// Completes settling or closing an [`UnstartedQueue`] if `put` unwinds during
/// a move, matching Pekko's `UnstartedCell.replaceWith` `finally` swap
/// (`RepointableActorRef.scala:247-249`).
struct MoveFinishGuard<'a, F: Fn() -> bool> {
  queue: &'a UnstartedQueue,
  mailbox_is_closed: &'a F,
  outcomes: &'a mut MoveOutcomes,
  /// What a non-blocking move has taken from the queue and not forwarded yet.
  batch: VecDeque<Envelope>,
  non_blocking: bool,
  completed: bool,
}

impl<F: Fn() -> bool> Drop for MoveFinishGuard<'_, F> {
  fn drop(&mut self) {
    if self.completed {
      return;
    }
    self.outcomes.refuse_all(mem::take(&mut self.batch));
    self.outcomes.refuse_all(self.queue.buffer.drain());
    let closed = !self.queue.shares_real() && (self.queue.closed.load(Ordering::SeqCst) || (self.mailbox_is_closed)());
    if self.non_blocking {
      let drained_late = self.queue.late.with(|late| {
        let drained = mem::take(late);
        if closed || (!self.queue.shares_real() && self.queue.closed.load(Ordering::SeqCst)) {
          self.queue.closed.store(true, Ordering::Release);
        } else {
          self.queue.settled.store(true, Ordering::Release);
        }
        self.queue.moving.store(false, Ordering::Release);
        drained
      });
      self.outcomes.refuse_all(drained_late);
    } else if closed {
      self.queue.closed.store(true, Ordering::Release);
    } else {
      self.queue.settled.store(true, Ordering::Release);
    }
  }
}
