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

//! The mailbox of one actor.

mod acquire_cell;
mod actor_in_slot;
mod cell;
mod cell_slot;
mod close_drain;
mod dispatcher_observer;
mod gate;
mod next;
mod offer;
mod processing_guard;
mod reservation_tracker;
mod run;
mod run_outcome;
mod run_ref;
mod run_report;
mod sender_admissions;
mod status;
mod system_batch_guard;
mod system_queue;
mod waiting_run;

use alloc::{boxed::Box, vec::Vec};
use core::{cell::Cell, mem, time::Duration};

use portable_atomic::{fence, AtomicBool, Ordering};

use crate::kernel::{
  actor::actor_ref::{ActorRef, CreatorKey},
  dispatch::{
    balancing_dispatcher::BalancingTeam,
    calling_thread::{ManualExecutor, ManualTask},
    message_queue::{ClassifiedEnvelope, MessageQueue, UnstartedQueue},
    pool::PoolAttachment,
    RunLimits, SystemMessage, Throughput,
  },
  message::Envelope,
  sync::{Arc, LockCell, Weak},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::PanicPayload;

pub(crate) use acquire_cell::AcquireCell;
pub(crate) use cell::MailboxCell;
pub(crate) use cell_slot::CellSlot;
pub(crate) use close_drain::CloseDrain;
use dispatcher_observer::DispatcherObserver;
pub(crate) use gate::MailboxGate;
pub(crate) use next::Next;
pub(crate) use offer::Offer;
use processing_guard::ProcessingGuard;
pub(crate) use reservation_tracker::ReservationTracker;
pub(crate) use run::MailboxRun;
pub(crate) use run_outcome::RunOutcome;
pub(crate) use run_ref::RunRef;
pub(crate) use run_report::RunReport;
pub(crate) use sender_admissions::SenderAdmissions;
pub(crate) use status::MailboxStatus;
use system_batch_guard::SystemBatchGuard;
pub(crate) use system_queue::SystemQueue;
use waiting_run::WaitingRun;

#[cfg(test)]
#[path = "mailbox_test.rs"]
mod tests;

/// The mailbox of one actor: its status, the gate, its queue of normal
/// messages, its queue of system messages, and the actor itself.
///
/// Mirrors `org.apache.pekko.dispatch.Mailbox`.
/// The behaviour of the status and of scheduling is the fixed mailbox of
/// `specs/mailbox_scheduling.qnt`.
///
/// **The gate.** The status says whether the mailbox is closed, and the gate
/// guards the close and the queue of system messages. A queue that
/// [closes on its drain](MessageQueue::closes_on_drain), as the default one
/// does, knows of the close too, because only a close drains it. No other
/// queue does. A mailbox of a balancing team shares its queue with the team:
/// a sender puts the message on the shared queue without looking at the gate,
/// and closing leaves the shared queue to the rest of the team (Pekko's
/// `BalancingDispatcher.scala:75-90` and `:106-109`). Until the guardian has
/// started an attached member, what is sent to it waits in its own mailbox and
/// goes through the gate, as for any other actor.
///
/// **Scheduling.** [`try_schedule`](Self::try_schedule) reads whether a run
/// would have work, then sets the scheduled bit with one `fetch_or`; only the
/// caller that turned the bit on gets the [`MailboxRun`] to hand to the pool.
/// Every path reserves this way: a sender, a sender of a system message, and
/// the end of a run.
///
/// **The waiting run.** A run of a mailbox with an executor waits in the
/// mailbox itself, and its ticket names it (#105). Whoever takes it there
/// owns it. The end of the system looks for these runs in its actor table, so
/// a mailbox outside the table keeps none, and once the end has been asked
/// for every run waits in the list of the system.
///
/// **The way back.** A mailbox of an actor knows the dispatcher that runs it
/// only through a `Weak`, the one edge out of the mailbox.
// A closed mailbox accepts no new message, but a shared queue may outlive it.
// Pekko promises less: a message that meets the close can vanish
// (docs/pekko-differences/2412-late-send-to-closing-mailbox.yaml). So this is
// no promise to users, and it is written here and not in the rustdoc
// (docs/guides/porting-rules.md).
// A normal send to a mailbox with a settled queue of its own takes no gate,
// as Pekko's `Mailbox.enqueue` takes no lock (#2325). A queue that closes on
// its drain, as the default one does, takes the message or hands it back by
// itself (#95). For any other, `admissions` lets the send on to the queue
// while the mailbox is open, and `close` waits for it before draining. A
// mailbox with a queue of its own takes the gate and then the queue's lock;
// a queue takes the gate only from a call made outside it.
//
// A queue may be the user's, and Pekko lets it send any message to its own
// actor from any call. A system message takes the gate, so the gate is left
// before the queue classifies an envelope (invariant I16), puts one first, takes
// one that waited for the actor's start, or is drained (#2528). Three calls of
// `enqueue_classified` still run inside the gate, and a queue that sends a
// system message to its own actor from one of them panics or never returns: a
// send to a router's head that has not started routing, a send while the queue
// of an attached actor is being built, and the end of
// `UnstartedQueue::build_and_move`. #2439 removes the gate.
pub(crate) struct Mailbox<C> {
  status: MailboxStatus,
  /// The run that waits for a thread of the mailbox's executor (#105).
  waiting: WaitingRun,
  processing: AtomicBool,
  started: AtomicBool,
  pub(crate) ctd_lock: super::calling_thread::CallingThreadLock,
  gate: LockCell<MailboxGate<C>>,
  admissions: SenderAdmissions,
  /// Whether the gate's system queue holds a message, copied for senders.
  system_queued: AtomicBool,
  routing_head: AtomicBool,
  queue: Arc<dyn MessageQueue>,
  /// The balancing team that `queue` belongs to.
  team: Option<Arc<BalancingTeam<C>>>,
  is_logger_queue: bool,
  has_bounded_deque: bool,
  /// The executor of the mailbox's dispatcher among the executors of a
  /// system whose dispatchers run on pools, or `None` when the caller
  /// drives the mailbox by hand (#256).
  pool_slot: Option<usize>,
  /// What the mailbox's dispatcher reports to about its actor (#1750).
  pub(crate) observer: DispatcherObserver,
  /// How the mailbox holds the executor of `pool_slot` until it closes.
  attachment: Option<PoolAttachment>,
  limits: RunLimits,
  executor: Weak<ManualExecutor<C>>,
  reservations: Option<Arc<ReservationTracker>>,
  refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  refused_system_route: Option<Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>>,
  unstarted: Option<Arc<UnstartedQueue>>,
  /// The actor that created this mailbox's actor, which outlives its cell.
  pub(crate) creator: CreatorKey,
}

impl<C> Mailbox<C> {
  /// Releases one active reservation tracked by this mailbox's system.
  pub(crate) fn release_reservation(&self) {
    if let Some(reservations) = &self.reservations {
      reservations.release();
    }
  }
}

impl<C: MailboxCell> Mailbox<C> {
  /// Creates the mailbox of an actor that `executor` runs, with a queue of its
  /// own and its slot still empty: the actor goes in once it has been built.
  ///
  /// `refused_route` is the route an envelope this mailbox turns away
  /// takes, run on the sender's thread with the refused envelope (which
  /// names its recipient). It is required at creation, so a mailbox
  /// without one cannot be built: the system's executor passes the dead
  /// letter route when it spawns the actor, as Pekko's stopped actor is
  /// reached through the dead letter mailbox whose `enqueue` sends to
  /// `deadLetters` on the sender's thread.
  pub(crate) fn for_actor(
    queue: Arc<dyn MessageQueue>,
    limits: RunLimits,
    locks: &dyn LockFactory,
    executor: Weak<ManualExecutor<C>>,
    refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  ) -> Self {
    Self::with_queue(None, queue, None, limits, locks, executor, refused_route)
  }

  fn with_queue(
    cell: Option<Box<C>>,
    queue: Arc<dyn MessageQueue>,
    team: Option<Arc<BalancingTeam<C>>>,
    limits: RunLimits,
    locks: &dyn LockFactory,
    executor: Weak<ManualExecutor<C>>,
    refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  ) -> Self {
    let slot = match cell {
      | Some(cell) => CellSlot::Present(cell),
      | None => CellSlot::Empty,
    };
    Self {
      status: MailboxStatus::new(),
      waiting: WaitingRun::new(),
      processing: AtomicBool::new(false),
      started: AtomicBool::new(true),
      ctd_lock: super::calling_thread::CallingThreadLock::new(),
      gate: LockCell::new(
        locks.new_lock(),
        "Mailbox::gate",
        MailboxGate { system: SystemQueue::default(), cell: slot, startup_enqueues: None },
      ),
      admissions: SenderAdmissions::new(),
      system_queued: AtomicBool::new(false),
      routing_head: AtomicBool::new(false),
      queue,
      team,
      is_logger_queue: false,
      has_bounded_deque: false,
      pool_slot: None,
      observer: DispatcherObserver::default(),
      attachment: None,
      limits,
      executor,
      reservations: None,
      refused_route,
      refused_system_route: None,
      unstarted: None,
      creator: CreatorKey::new(),
    }
  }

  /// Makes the mailbox one of `team`, whose queue it was created with. It
  /// joins the team when its actor starts ([`attach`](Self::attach)).
  pub(crate) fn with_team(mut self, team: Option<Arc<BalancingTeam<C>>>) -> Self {
    self.team = team;
    self
  }

  /// Returns whether the mailbox shares its queue with a balancing team.
  pub(crate) fn has_team(&self) -> bool {
    self.team.is_some()
  }

  /// Marks the mailbox of an attached actor whose queue is `unstarted`.
  pub(crate) fn with_unstarted_queue(mut self, unstarted: Arc<UnstartedQueue>) -> Self {
    self.unstarted = Some(unstarted);
    self
  }

  /// Returns the queue of an attached actor that waits for its guardian.
  pub(crate) fn unstarted_queue(&self) -> Option<&Arc<UnstartedQueue>> {
    self.unstarted.as_ref()
  }

  /// Builds an attached actor's real queue ([`UnstartedQueue::build_and_move`]).
  ///
  /// The enqueues are not noted for a router's head: the head has not started,
  /// and only this thread opens its routing before that.
  ///
  /// A balancing team is told of each message moved to its queue, as the
  /// `replaceWith` of Pekko's `UnstartedCell` sends each to the new cell.
  /// `rejected` is called, outside every lock, for each of them whose run the
  /// executor refused twice, as that send reports its receiver
  /// (`RepointableActorRef.scala:242-243`, `Dispatch.scala:172-179`).
  pub(crate) fn build_unstarted_queue(
    &self,
    refused: impl FnMut(Envelope),
    mut rejected: impl FnMut(),
  ) -> Option<PanicPayload> {
    let moved = Cell::new(0_usize);
    let put = |real: &dyn MessageQueue, classified: ClassifiedEnvelope| {
      let put = match &self.team {
        | Some(team) => team.put(classified),
        | None => real.enqueue_classified(classified),
      };
      moved.set(moved.get() + usize::from(put.is_ok()));
      put
    };
    let offer = |real: &dyn MessageQueue, classified: ClassifiedEnvelope| {
      // The queue of a team takes it for the others when this member is closed.
      if self.team.is_some() {
        return put(real, classified).err();
      }
      match self.admissions.admit(classified, |classified| put(real, classified)) {
        | Ok(offered) => offered.err(),
        | Err(closed) => Some(closed.into_envelope()),
      }
    };
    let in_gate = |work: &mut dyn FnMut(bool)| self.gate.with(|_| work(self.status.is_closed()));
    let failure = self.unstarted.as_ref()?.build_and_move(in_gate, offer, put, refused);
    for _ in 0..moved.get() {
      let Some(run) = self.reserve_teammate() else { break };
      if !self.hand_over(ManualTask::Run(run)) {
        rejected();
      }
    }
    failure
  }

  /// Marks a router's head before any sender reaches it: its normal sends
  /// stay inside the gate, which counts the enqueues of its startup.
  pub(crate) fn mark_routing_head(&self) {
    self.routing_head.store(true, Ordering::Release);
  }

  /// Returns whether a normal send may skip the gate.
  fn sends_without_gate(&self) -> bool {
    !self.routing_head.load(Ordering::Acquire) && self.unstarted.as_ref().is_none_or(|unstarted| unstarted.is_settled())
  }

  /// Returns whether an attached actor's real queue has been built.
  fn is_pointed(&self) -> bool {
    self.unstarted.as_ref().is_none_or(|unstarted| unstarted.has_real())
  }

  /// Returns whether a send classified while `pointed_before` held offers
  /// once more, classified by the real queue built since.
  fn offers_again(&self, pointed_before: bool) -> bool {
    !pointed_before && self.is_pointed()
  }

  /// Holds incoming messages without scheduling until the parent starts the mailbox.
  pub(crate) fn with_deferred_start(mut self, deferred: bool) -> Self {
    *self.started.get_mut() = !deferred;
    self
  }

  /// Attaches the system-wide reservation tracker to this mailbox at actor creation time.
  pub(crate) fn with_reservations(mut self, reservations: Arc<ReservationTracker>) -> Self {
    self.reservations = Some(reservations);
    self
  }

  /// Installs the route that handles a system message this mailbox turns away
  /// once closed, run on the sender's thread.
  pub(crate) fn with_refused_system_route(mut self, route: Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>) -> Self {
    self.refused_system_route = Some(route);
    self
  }

  /// Runs the refused route on this (the sender's) thread. The route is
  /// called through the reference the mailbox holds, so a routing clones
  /// no handle and walks no way back.
  pub(crate) fn route_refused(&self, envelope: Envelope) {
    (self.refused_route)(envelope);
  }

  /// Runs the refused system-message route on this (the sender's) thread when
  /// the mailbox is closed.
  pub(crate) fn route_refused_system(&self, message: SystemMessage, recipient: ActorRef) {
    if let Some(route) = &self.refused_system_route {
      route(message, recipient);
    }
  }

  /// Puts a normal message on the queue and, when this send wins the
  /// scheduled bit, hands the run to the dispatcher (Pekko's
  /// `dispatcher.dispatch`: `enqueue` then `registerForExecution`).
  ///
  /// Returns `Ok(false)` when the message is queued but the executor refused
  /// the ticket of this send twice ([`hand_over`](Self::hand_over)).
  ///
  /// # Errors
  ///
  /// Hands the envelope back when [`enqueue`](Self::enqueue) does.
  pub(crate) fn send(mailbox: &Arc<Self>, envelope: Envelope) -> Result<bool, Envelope> {
    mailbox.enqueue(envelope)?;
    Ok(Self::reserve_for_message(mailbox).is_none_or(|run| mailbox.hand_over(ManualTask::Run(run))))
  }

  /// Queues a normal router message during startup, or returns it for direct
  /// routing once the head has drained its startup work. The flag beside it
  /// is `false` when the message is queued but the executor refused the ticket
  /// of this send twice ([`hand_over`](Self::hand_over)).
  pub(crate) fn send_for_routing(
    mailbox: &Arc<Self>,
    buffering: &AtomicBool,
    envelope: Envelope,
  ) -> Result<(Option<Envelope>, bool), Envelope> {
    if !buffering.load(Ordering::Acquire)
      || mailbox.empty_routing_queue_at(buffering).is_some_and(|enqueues| mailbox.open_routing_at(buffering, enqueues))
    {
      return if mailbox.is_closed() { Err(envelope) } else { Ok((Some(envelope), true)) };
    }
    Self::send_after_routing_check(mailbox, buffering, envelope)
  }

  fn send_after_routing_check(
    mailbox: &Arc<Self>,
    buffering: &AtomicBool,
    envelope: Envelope,
  ) -> Result<(Option<Envelope>, bool), Envelope> {
    let mut envelope = envelope;
    let to_route = loop {
      let pointed_before = mailbox.is_pointed();
      let classified = mailbox.queue.classify(envelope);
      let offered = mailbox.gate.with(|gate| {
        if mailbox.is_closed() {
          Err(classified.into_envelope())
        } else if !buffering.load(Ordering::Relaxed) {
          Ok(Ok(Some(classified.into_envelope())))
        } else if mailbox.offers_again(pointed_before) {
          Ok(Err(classified.into_envelope()))
        } else {
          gate.note_normal_enqueue();
          mailbox.queue.enqueue_classified(classified).map(|()| Ok(None))
        }
      })?;
      match offered {
        | Ok(to_route) => break to_route,
        | Err(again) => envelope = again,
      }
    };
    let dispatched = to_route.is_some() || Self::schedule(mailbox);
    Ok((to_route, dispatched))
  }

  /// Puts a system message on the system queue and, when this send wins the
  /// scheduled bit, hands the run to the dispatcher (Pekko's
  /// `systemDispatch`).
  ///
  /// Returns `Ok(false)` as [`send`](Self::send) does.
  ///
  /// # Errors
  ///
  /// Hands the message back when [`system_enqueue`](Self::system_enqueue)
  /// does.
  pub(crate) fn system_send(mailbox: &Arc<Self>, message: SystemMessage) -> Result<bool, SystemMessage> {
    mailbox.system_enqueue(message)?;
    Ok(Self::schedule(mailbox))
  }

  /// Puts `envelopes` ahead of every queued message, keeping their order, and
  /// schedules the mailbox (`unstashAll`'s `enqueueFirst`).
  ///
  /// # Errors
  ///
  /// Hands the envelopes back when the mailbox is closed or its queue cannot
  /// put them first.
  pub(crate) fn send_first(mailbox: &Arc<Self>, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    let attempted = envelopes.len();
    let result = mailbox.enqueue_first(envelopes);
    let should_schedule = match &result {
      | Ok(()) => true,
      | Err(refused) => refused.len() < attempted,
    };
    if should_schedule {
      Self::schedule(mailbox);
    }
    result
  }

  /// Puts `envelopes` ahead of every queued message, outside the gate
  /// (Pekko's `StashSupport.enqueueFirst`). Only the run of the actor calls it.
  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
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
  fn offer(&self, envelope: Envelope) -> Offer {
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

  /// Puts a system message on the system queue and raises the "has system
  /// messages" flag, both inside the gate, so that nobody who looks at the
  /// queue sees the message before the flag.
  ///
  /// # Errors
  ///
  /// Hands the message back when the mailbox is closed. The caller sends it
  /// to dead letters, which answer a `Watch` with a `DeathWatchNotification`
  /// (Pekko's `Mailbox.systemEnqueue`, invariant I12).
  pub(crate) fn system_enqueue(&self, message: SystemMessage) -> Result<(), SystemMessage> {
    let status = &self.status;
    let executor =
      if matches!(&message, SystemMessage::DeathWatchNotification { .. }) { self.executor() } else { None };
    self.gate.with(|gate| {
      if status.is_closed() {
        Err(message)
      } else {
        if let Some(executor) = &executor {
          executor.inc_pending_dwms();
        }
        gate.system.push_back(message);
        gate.mirror_system_queue(&self.system_queued);
        status.raise_system_flag();
        Ok(())
      }
    })
  }

  /// Reserves the mailbox for a run: reads whether a run would have work, takes
  /// the run's place in the count of the system's live work, and sets the
  /// scheduled bit with one `fetch_or`. Returns the run when this call turned
  /// the bit on in an open mailbox; the caller hands it to the pool. Pekko's
  /// `registerForExecution` up to `execute`.
  ///
  /// Before the bit is set, the work may be handled by the run that is still
  /// going, so the run returned may find nothing to do. Pekko has the same
  /// empty run, and the user never sees it.
  ///
  /// The place comes before the bit, so whoever loses the bit to a run finds
  /// that run in the count. A run that ends and a sender both leave messages to
  /// the run that has the bit, and the end of the system asks the count whether
  /// any work is left. A caller that loses the bit gives its place back. A drive
  /// of the end may have found the place meanwhile and have left the end to this
  /// caller, which hands it on.
  pub(crate) fn try_schedule(mailbox: &Arc<Self>) -> Option<MailboxRun<C>> {
    fence(Ordering::SeqCst);
    Self::try_schedule_after_fence(mailbox)
  }

  /// [`try_schedule`](Self::try_schedule) for a caller that has put its fence
  /// between what it wrote and this read already.
  pub(crate) fn try_schedule_after_fence(mailbox: &Arc<Self>) -> Option<MailboxRun<C>> {
    if !mailbox.has_run_to_make() {
      return None;
    }
    if mailbox.reservations.as_ref().is_some_and(|reservations| !reservations.try_acquire()) {
      return None;
    }
    if mailbox.status.set_as_scheduled() {
      return Some(MailboxRun::new(Arc::clone(mailbox)));
    }
    mailbox.release_reservation();
    if let Some(executor) = mailbox.executor() {
      executor.hand_end_on();
    }
    None
  }

  pub(crate) fn reserve(&self) -> bool {
    self.can_be_scheduled() && self.status.set_as_scheduled()
  }

  // Reads what the queues hold, not the flag: the flag may stay up after its
  // message has been handled, and reading it would reserve runs with nothing
  // to do. The system queue is read only when the normal queue gives no work.
  // A queue is read only when the status leaves it a say: never for a closed
  // mailbox, and only the system queue for a suspended one.
  // A set scheduled bit settles the reservation as the `fetch_or` would, as
  // Pekko's `setAsScheduled` reads before its CAS (#2325).
  //
  // The fence puts a sender's enqueue-then-read and a run's clear-then-read in
  // one order. Nothing else does: a send to the default queue takes no lock.
  // Without the fence each side may miss what the other has just written, and
  // the message stays on a queue that nobody runs. The model `wake_up` of
  // tools/kernel-loom-tests fails then.
  fn can_be_scheduled(&self) -> bool {
    fence(Ordering::SeqCst);
    self.has_run_to_make()
  }

  fn has_run_to_make(&self) -> bool {
    self.is_started()
      && !self.status.is_scheduled()
      && self.status.can_be_scheduled(|| self.queue.has_messages(), || self.has_queued_system_messages())
  }

  /// Returns whether the actor reference has been pointed (Pekko's `RepointableActorRef.isStarted`).
  pub(crate) fn is_started(&self) -> bool {
    self.started.load(Ordering::Acquire)
  }

  // Observe a custom queue outside the gate. A later enqueue invalidates
  // the observation, even if that sender has yet to schedule the head.
  fn empty_routing_queue_at(&self, buffering: &AtomicBool) -> Option<u64> {
    if !self.is_started() {
      return None;
    }
    let enqueues =
      self.gate.with(|gate| buffering.load(Ordering::Relaxed).then(|| *gate.startup_enqueues.get_or_insert(0)))?;
    (!self.has_messages()).then_some(enqueues)
  }

  fn open_routing_at(&self, buffering: &AtomicBool, enqueues: u64) -> bool {
    self.gate.with(|gate| {
      if gate.startup_enqueues != Some(enqueues)
        || self.is_closed()
        || !gate.system.is_empty()
        || self.status.is_scheduled()
      {
        return false;
      }
      gate.startup_enqueues = None;
      buffering.store(false, Ordering::Release);
      true
    })
  }

  /// Lets a router head that was pointed with nothing buffered route
  /// directly from now on, as Pekko's `RepointableActorRef` swaps in the
  /// routed cell once `replaceWith` finds the unstarted queue empty
  /// (`RepointableActorRef.scala:224-250`). A head that holds messages keeps
  /// buffering until it has routed them.
  ///
  /// The queue is read outside the gate, and an enqueue counted after the
  /// read keeps the head buffering (invariant I16).
  pub(crate) fn open_routing_if_empty(&self, buffering: &AtomicBool) {
    let Some(enqueues) =
      self.gate.with(|gate| buffering.load(Ordering::Relaxed).then(|| *gate.startup_enqueues.get_or_insert(0)))
    else {
      return;
    };
    if self.has_messages() {
      return;
    }
    self.gate.with(|gate| {
      if gate.startup_enqueues != Some(enqueues) || self.is_closed() {
        return;
      }
      gate.startup_enqueues = None;
      buffering.store(false, Ordering::Release);
    });
  }

  /// Points a deferred mailbox and puts `Create` ahead of its buffered system messages.
  pub(crate) fn point_and_enqueue_create(mailbox: &Arc<Self>) {
    if mailbox.point() {
      Self::attach(mailbox);
    }
  }

  fn point(&self) -> bool {
    self.gate.with(|gate| {
      if self.is_closed() || self.is_started() {
        return false;
      }
      gate.system.push_front(SystemMessage::Create);
      gate.mirror_system_queue(&self.system_queued);
      self.status.raise_system_flag();
      self.started.store(true, Ordering::Release);
      true
    })
  }

  // A system message that arrives after the read schedules the mailbox itself.
  fn has_queued_system_messages(&self) -> bool {
    self.system_queued.load(Ordering::Acquire)
  }

  /// Adds one to the suspend count and returns whether the mailbox was not
  /// suspended before. Only the thread that runs the actor calls it; a suspend
  /// from outside is a [`SystemMessage::Suspend`] (invariant I4).
  pub(crate) fn suspend(&self) -> bool {
    self.observer.suspend();
    self.status.suspend()
  }

  /// Takes one from the suspend count, stopping at zero, and returns whether
  /// the mailbox is no longer suspended. Only the actor's running thread calls it.
  pub(crate) fn resume(&self) -> bool {
    let resumed = self.status.resume();
    self.observer.resume();
    resumed
  }

  /// Marks a logger queue, whose drained messages flush to the event sink on close.
  pub(crate) fn with_logger_queue(mut self, is_logger_queue: bool) -> Self {
    self.is_logger_queue = is_logger_queue;
    self
  }

  /// Returns whether this mailbox is backed by a logger queue.
  pub(crate) fn is_logger_queue(&self) -> bool {
    self.is_logger_queue
  }

  /// Marks a queue whose front insertion can overflow.
  pub(crate) fn with_bounded_deque(mut self, has_bounded_deque: bool) -> Self {
    self.has_bounded_deque = has_bounded_deque;
    self
  }

  /// The mailbox, run on and attached to the executor `slot` of its system's pools.
  pub(crate) fn with_pool_slot(mut self, slot: Option<usize>) -> Self {
    self.pool_slot = slot;
    self.attachment = slot.and_then(|slot| self.executor.upgrade().and_then(|executor| executor.pool()?.attach(slot)));
    self
  }

  /// The mailbox, on its own executor `slot` of the pools, shut down when it closes (`PinnedDispatcher`).
  pub(crate) fn with_pinned_slot(mut self, slot: usize) -> Self {
    self.pool_slot = Some(slot);
    self.attachment = Some(PoolAttachment::Pinned { slot });
    self
  }

  /// Attaches `actor` to the dispatcher observer before publication (#1750).
  pub(crate) fn attach_observer(&self, actor: &ActorRef) {
    self.observer.attach(self.attachment.as_ref().and_then(PoolAttachment::interceptor), actor);
  }

  /// Returns whether a run goes on the thread that reserves it (#259).
  pub(crate) fn runs_on_calling_thread(&self) -> bool {
    self.limits.runs_on_calling_thread()
  }

  /// Returns the executor of the system's pools this mailbox runs on.
  pub(crate) fn pool_slot(&self) -> Option<usize> {
    self.pool_slot
  }

  /// Returns whether a front insertion can fail because the queue is full.
  pub(crate) fn has_bounded_deque(&self) -> bool {
    self.has_bounded_deque
  }

  /// Closes the mailbox and returns what it held: the normal messages (of a balancing team, only
  /// those kept until the actor starts), the system messages in order, and the parked cell if it
  /// was in its slot. The caller routes or drops them outside every lock. Closing a closed mailbox returns empty.
  pub(crate) fn close(&self) -> CloseDrain<C> {
    // A member leaves its team before it closes, as `unregister` does
    // (`BalancingDispatcher.scala:100-104`).
    if let Some(team) = &self.team {
      team.leave(self);
    }
    // The gate decides who closes the mailbox and turns every later sender
    // away. The queue is drained after the gate, as Pekko's `cleanUp` runs
    // outside every lock: the drain, and a sender that is still inside the
    // queue, may send a system message to this mailbox, which takes the gate
    // (#2528). Until the drain is over others see a closed mailbox that still
    // has messages, as in Pekko, and a second `close` returns at once. Nothing
    // is dropped inside the gate: what was held is moved out and returned.
    let held = self.gate.with(|gate| {
      if self.status.become_closed() {
        self.admissions.seal();
        let system = mem::take(&mut gate.system);
        gate.mirror_system_queue(&self.system_queued);
        let cell = match mem::replace(&mut gate.cell, CellSlot::Closed) {
          | CellSlot::Present(cell) => Some(cell),
          | CellSlot::Empty | CellSlot::Closed => None,
        };
        Some((system, cell))
      } else {
        None
      }
    });
    match held {
      | None => CloseDrain::empty(),
      | Some((system, cell)) => {
        let messages = if self.has_team() {
          self.unstarted.as_ref().map_or_else(Vec::new, |unstarted| unstarted.drain())
        } else {
          self.admissions.await_retired();
          self.queue.drain()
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
        CloseDrain { messages, system: Vec::from(system), cell }
      },
    }
  }

  /// Detaches the closed mailbox from its dispatcher (`MessageDispatcher.detach`).
  fn detach_from_pool(&self) {
    self.observer.unregister();
    if let Some(attachment) = &self.attachment {
      attachment.release(self.executor().as_ref().and_then(|executor| executor.pool()));
    }
  }

  /// Returns whether the suspend count is above zero (Pekko's
  /// `isSuspended`).
  pub(crate) fn is_suspended(&self) -> bool {
    self.status.is_suspended()
  }

  /// Returns the status word (Pekko's `currentStatus`).
  pub(crate) fn current_status(&self) -> u32 {
    self.status.current()
  }

  /// Returns the number of suspends that still wait for an answer.
  pub(crate) fn suspend_count(&self) -> usize {
    self.status.suspend_count()
  }

  /// Returns whether the mailbox is closed.
  pub(crate) fn is_closed(&self) -> bool {
    self.status.is_closed()
  }

  /// Returns whether the queue of normal messages holds a message. For a
  /// shared queue, the messages may be for any member of the team.
  pub(crate) fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  /// Returns whether this mailbox is currently scheduled and actively invoking
  /// a normal message (Pekko's `isScheduled && currentMessage != null`).
  pub(crate) fn is_processing_message(&self) -> bool {
    self.status.is_scheduled() && self.processing.load(Ordering::Acquire)
  }

  /// Returns how many normal messages the queue holds.
  pub(crate) fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  /// Acquires the actor cell for a run under the same gate lock that decides
  /// closure, distinguishing a closed mailbox from an invariant I1 collision.
  pub(crate) fn acquire_cell_for_run(&self) -> AcquireCell<C> {
    self.gate.with(|gate| match mem::replace(&mut gate.cell, CellSlot::Empty) {
      | CellSlot::Present(cell) => AcquireCell::Acquired(cell),
      | CellSlot::Closed => {
        gate.cell = CellSlot::Closed;
        AcquireCell::Closed
      },
      | CellSlot::Empty => AcquireCell::Occupied,
    })
  }

  /// Returns the actor cell to its slot under the gate lock. If the mailbox
  /// closed while the cell was out, leaves the slot closed and hands the cell
  /// back so the caller drops it outside the lock.
  pub(crate) fn release_cell(&self, cell: Box<C>) -> Option<Box<C>> {
    self.gate.with(|gate| match gate.cell {
      | CellSlot::Empty => {
        gate.cell = CellSlot::Present(cell);
        None
      },
      | CellSlot::Closed => Some(cell),
      | CellSlot::Present(_) => {
        debug_assert!(false, "the cell was put back twice");
        Some(cell)
      },
    })
  }

  /// Returns whether the actor is in its slot.
  pub(crate) fn has_cell(&self) -> bool {
    self.gate.with(|gate| matches!(gate.cell, CellSlot::Present(_)))
  }

  /// Puts the actor back after a run, or drops it outside the lock if the
  /// mailbox has closed.
  pub(crate) fn put_back_cell(&self, cell: Box<C>) {
    drop(self.release_cell(cell));
  }

  pub(crate) fn set_as_idle(&self) {
    self.status.set_as_idle();
  }

  // A run that unwinds out of the system queue has lowered the flag; raise
  // it again while a message is left, so the next run does not skip it.
  pub(crate) fn raise_system_flag_if_queued(&self) {
    let status = &self.status;
    self.gate.with(|gate| {
      if !gate.system.is_empty() {
        status.raise_system_flag();
      }
    });
  }

  /// Moves the waiting system messages into one drain, inside the gate:
  /// the flag comes down as the messages move, so a message that arrives
  /// after the move raises the flag again and waits in the queue for the
  /// next drain. The whole queue moves, so what it allocated for a burst is
  /// released outside the gate once the drain has handled it. A closed
  /// mailbox hands nothing over.
  fn take_system_batch(&self) -> SystemQueue {
    let status = &self.status;
    self.gate.with(|gate| {
      if status.is_closed() {
        SystemQueue::default()
      } else {
        status.clear_system_flag();
        let batch = mem::take(&mut gate.system);
        gate.mirror_system_queue(&self.system_queued);
        batch
      }
    })
  }

  /// Puts an acquired batch's unhandled tail back ahead of what the queue
  /// has gathered since the batch was taken, keeping the tail's order,
  /// and raises the flag while anything waits. A mailbox that closed in
  /// the meantime takes nothing back: the tail is dropped outside the
  /// gate instead.
  fn restore_system_batch(&self, tail: SystemQueue) {
    if tail.is_empty() {
      return;
    }
    let status = &self.status;
    let refused = self.gate.with(|gate| {
      if status.is_closed() {
        Some(tail)
      } else {
        let queued = mem::replace(&mut gate.system, tail);
        gate.system.append(queued);
        gate.mirror_system_queue(&self.system_queued);
        status.raise_system_flag();
        None
      }
    });
    drop(refused);
  }

  /// Handles every waiting system message (Pekko's
  /// `processAllSystemMessages`). One drain takes the whole queue at
  /// once and handles its messages in order; messages sent while a drain
  /// runs wait in the queue and form the next drain, which runs before
  /// the next normal message. When a call in the drain closes the
  /// mailbox, the close clean-up runs inside that call, and the drain
  /// then hands its unhandled tail to the cell's closed route, one
  /// message at a time and in order, instead of invoking it. A call that
  /// unwinds out of the drain leaves its tail with the batch guard,
  /// which restores it ahead of newer arrivals while the mailbox is
  /// open and drops it once the mailbox has closed.
  pub(crate) fn process_all_system_messages(&self, cell: &mut C, env: &mut C::Env<'_>) {
    loop {
      // Return without locking the system queue.
      if self.status.is_closed() || !self.status.has_system_messages() {
        return;
      }
      let batch = self.take_system_batch();
      if batch.is_empty() {
        return;
      }
      let mut guard = SystemBatchGuard { mailbox: self, batch };
      while let Some(message) = guard.batch.pop_front() {
        cell.system_invoke(env, self, message);
        if self.status.is_closed() {
          let mut tail = mem::take(&mut guard.batch);
          drop(guard);
          while let Some(message) = tail.pop_front() {
            cell.route_closed_system_message(env, self, message);
          }
          return;
        }
      }
      drop(guard);
    }
  }

  /// Hands normal messages to the actor, up to the throughput (or `budget`
  /// when one is given) and the deadline, and handles the system messages
  /// that arrive after each one (Pekko's `processMailbox`). It looks at the
  /// flag, not at the system queue, after each message. A message after which
  /// the actor yields ends the run there. Returns how many messages it took.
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
