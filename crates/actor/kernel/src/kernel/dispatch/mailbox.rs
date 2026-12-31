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
mod calling_thread;
mod cell;
mod cell_slot;
mod close_drain;
mod dispatcher_observer;
mod execution;
mod final_drain;
mod handled_run;
mod next;
mod offer;
pub(crate) mod own_queue;
mod processing_guard;
mod refused;
mod reservation_tracker;
mod routing_startup;
mod run;
mod run_outcome;
mod run_report;
mod status;
mod waiting_run;

use alloc::{boxed::Box, vec::Vec};
use core::{hint, mem};

use portable_atomic::{fence, AtomicBool, AtomicUsize, Ordering};

use crate::kernel::{
  actor::actor_ref::{ActorRef, CreatorKey},
  dispatch::{
    balancing_dispatcher::BalancingTeam,
    calling_thread::ManualExecutor,
    message_queue::{ClassifiedEnvelope, CustomQueue, MessageQueue, UnstartedQueue},
    pool::{DispatcherPool, ExecutorLink, LazyDispatcherExecutor, PoolAttachment, SecondRefusal},
    RunLimits, SystemMessage,
  },
  execution_host,
  executor::children::ActorNode,
  message::Envelope,
  sync::{
    atomic_list::{AtomicList, EarliestFirst},
    Arc, SetOnce, Weak,
  },
};
use fraktor_actor_domain::executor::CallingThreadLockDecision;
use fraktor_actor_port::supervision::FailureCatcher;

pub(crate) use acquire_cell::AcquireCell;
pub(crate) use cell::MailboxCell;
pub(crate) use cell_slot::CellSlot;
pub(crate) use close_drain::CloseDrain;
use dispatcher_observer::DispatcherObserver;
pub(crate) use final_drain::FinalDrain;
pub(crate) use handled_run::HandledRun;
pub(crate) use next::Next;
use offer::Offer;
use own_queue::{MailboxQueue, OwnConsumer, OwnQueue, Seat};
use processing_guard::ProcessingGuard;
pub(crate) use refused::Refused;
pub(crate) use reservation_tracker::ReservationTracker;
use routing_startup::RoutingStartup;
pub(crate) use run::MailboxRun;
pub(crate) use run_outcome::RunOutcome;
pub(crate) use run_report::RunReport;
pub(crate) use status::MailboxStatus;
use waiting_run::WaitingRun;

#[cfg(test)]
#[path = "mailbox_test.rs"]
mod tests;

#[cfg(test)]
mod system_message_list_mbt_test;

/// The mailbox of one actor: its lock-free status word, its atomic cell slot,
/// its queue of normal messages, its lock-free list of system messages, and its
/// scheduling state.
///
/// Mirrors `org.apache.pekko.dispatch.Mailbox` (`Mailbox.scala:77-370`): the
/// mailbox itself holds no lock. Every state transition (status, system queue,
/// actor cell slot, startup routing cutover, and waiting run) uses atomic
/// operations, so a custom queue may call back into its own mailbox from any
/// method without deadlocking.
///
/// **Closing without waiting.** [`close`](Self::close) atomically sets the
/// closed bit, closes the system-message list and the cell slot, and drains
/// the queue without waiting for senders inside a custom queue. A queue that
/// [closes on its drain](MessageQueue::closes_on_drain), as the default one
/// does, rejects late senders on its own. For any other queue, `close` marks
/// `drained` with `SeqCst`, issues a `SeqCst` fence, and performs a conditional
/// second drain if messages arrived in the gap; any sender whose enqueue
/// finishes after `drained` drains the late envelopes and routes them to dead
/// letters. A mailbox of a balancing
/// team shares its queue with the team and leaves it to the rest of the team
/// (`BalancingDispatcher.scala:75-90`, `:106-109`).
///
/// **System messages.** They lie on a lock-free list whose front says whether
/// one waits and whether the mailbox still takes them, as in Pekko's
/// `DefaultSystemMessageQueue` (`Mailbox.scala:487-527`). The run of the
/// mailbox takes them all at once, and the close leaves the mark there that
/// turns later ones away. `specs/system_message_list.qnt` describes the steps.
///
/// **Scheduling.** [`try_schedule`](Self::try_schedule) reads whether a run
/// would have work, then sets the scheduled bit with one `fetch_or`; only the
/// caller that turned the bit on gets the [`MailboxRun`] to hand to the pool.
/// Every path reserves this way: a sender, a sender of a system message, and
/// the end of a run.
///
/// **The waiting run.** A run of a mailbox with an executor waits in the
/// mailbox itself, and the executor gets that mailbox (#105, #2480). The task
/// that the executor has owns the run, and gives it up when it is dropped unrun.
/// Only a close takes the run earlier. The end of the system closes the
/// mailboxes of its actor table, so a mailbox outside the table keeps no run.
///
/// **The way back.** A mailbox of an actor knows the dispatcher that runs it
/// through a `Weak`. From its first hand-over until it closes it also keeps the
/// executor and the system in its [`ExecutorLink`] (#101).
// A closed mailbox accepts no new message, but a shared queue may outlive it.
// Pekko promises less: a message that meets the close can vanish
// (docs/pekko-differences/2412-late-send-to-closing-mailbox.yaml). So this is
// no promise to users, and it is written here and not in the rustdoc
// (docs/guides/porting-rules.md).
pub(crate) struct Mailbox<C> {
  status: MailboxStatus,
  /// The run that waits for a thread of the mailbox's executor (#105).
  waiting: WaitingRun,
  processing: AtomicBool,
  started: AtomicBool,
  pub(crate) ctd_lock: super::calling_thread::CallingThreadLock,
  /// Calling-thread context currently running `resume` gather + status transition,
  /// or `usize::MAX` when idle (`CallingThreadDispatcher.scala:209-218`).
  pub(super) resume_owner: AtomicUsize,
  /// Count of calling-thread senders currently inside `offer_classified` +
  /// `is_suspended` observation.
  calling_enqueues: AtomicUsize,
  /// Lock-free atomic slot owning the actor cell while no run holds it.
  cell: CellSlot<Seat<C>>,
  /// The consumer of the mailbox's own queue while the run handles system messages.
  /// One of these may stop the actor, and the close then drains the buffer as well.
  lent: CellSlot<OwnConsumer>,
  /// Lock-free startup cutover state for a router head mailbox.
  routing: RoutingStartup,
  /// The last drain of the queue, by [`close`](Self::close).
  final_drain: FinalDrain,
  system: AtomicList<SystemMessage>,
  queue: MailboxQueue,
  /// The balancing team that `queue` belongs to.
  team: Option<Arc<BalancingTeam<C>>>,
  is_logger_queue: bool,
  has_bounded_deque: bool,
  /// The executor of the mailbox's dispatcher among the executors of a
  /// system whose dispatchers run on pools, or `None` when the caller
  /// drives the mailbox by hand (#256).
  pool_slot: Option<usize>,
  /// That executor and the way of its threads into the system, from the first
  /// hand-over on. Only the holder of the scheduled bit reads or replaces it, and a
  /// close empties it for good without waiting. A run on a thread of the executor
  /// has it out, as it has the actor, and puts it back before the mailbox becomes
  /// idle. A run that unwinds, or that a system refuses after its end, does not put
  /// it back, and the next hand-over learns the executor again.
  link: CellSlot<Arc<ExecutorLink<C>>>,
  /// What the mailbox's dispatcher reports to about its actor (#1750).
  pub(crate) observer: DispatcherObserver,
  /// How the mailbox holds the executor of `pool_slot` until it closes.
  attachment: Option<PoolAttachment>,
  limits: RunLimits,
  executor: Weak<ManualExecutor<C>>,
  reservations: Option<Arc<ReservationTracker>>,
  refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  late_drain_route: Option<Arc<dyn Fn(Vec<Envelope>) + Send + Sync>>,
  refused_system_route: Option<Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>>,
  /// Catches what a send to this mailbox throws. It never changes, so a sender
  /// reads it without a lock and without a way back to the system.
  failure_catcher: Option<Arc<dyn FailureCatcher>>,
  pub(crate) verifies_sends: bool,
  unstarted: Option<Arc<UnstartedQueue>>,
  /// The queue that the user's mailbox type makes for this actor alone. `queue` or
  /// `unstarted` leads to it.
  custom: Option<Arc<CustomQueue>>,
  /// The actor that created this mailbox's actor, which outlives its cell.
  pub(crate) creator: CreatorKey,
  /// Per-actor metadata and children container attached when the actor is installed.
  node: SetOnce<Arc<ActorNode>>,
}

impl<C> Mailbox<C> {
  /// Releases one active reservation tracked by this mailbox's system.
  pub(crate) fn release_reservation(&self) {
    if let Some(reservations) = &self.reservations {
      reservations.release();
    }
  }

  /// Attaches this actor's per-actor metadata and children container once at
  /// actor installation.
  pub(crate) fn attach_node(&self, node: Arc<ActorNode>) {
    drop(self.node.set(Box::new(node)));
  }

  /// Returns this actor's attached [`ActorNode`], once installed.
  pub(crate) fn actor_node(&self) -> Option<&Arc<ActorNode>> {
    self.node.get()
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
    executor: Weak<ManualExecutor<C>>,
    refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  ) -> Self {
    Self::with_queue(None, MailboxQueue::shared(queue), None, limits, executor, refused_route)
  }

  /// The same with a default queue that the mailbox shares with nobody.
  pub(crate) fn for_actor_with_own_queue(
    queue: OwnQueue,
    limits: RunLimits,
    executor: Weak<ManualExecutor<C>>,
    refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  ) -> Self {
    Self::with_queue(None, MailboxQueue::Own(queue), None, limits, executor, refused_route)
  }

  fn with_queue(
    cell: Option<C>,
    queue: MailboxQueue,
    team: Option<Arc<BalancingTeam<C>>>,
    limits: RunLimits,
    executor: Weak<ManualExecutor<C>>,
    refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  ) -> Self {
    Self {
      status: MailboxStatus::new(),
      waiting: WaitingRun::new(),
      processing: AtomicBool::new(false),
      started: AtomicBool::new(true),
      ctd_lock: super::calling_thread::CallingThreadLock::new(),
      resume_owner: AtomicUsize::new(usize::MAX),
      calling_enqueues: AtomicUsize::new(0),
      cell: CellSlot::new(cell.map(|cell| Box::new(Seat::new(cell, queue.take_consumer())))),
      lent: CellSlot::new(None),
      routing: RoutingStartup::open(),
      final_drain: FinalDrain::new(),
      system: AtomicList::new(),
      queue,
      team,
      is_logger_queue: false,
      has_bounded_deque: false,
      pool_slot: None,
      link: CellSlot::new(None),
      observer: DispatcherObserver::default(),
      attachment: None,
      limits,
      executor,
      reservations: None,
      refused_route,
      late_drain_route: None,
      refused_system_route: None,
      failure_catcher: None,
      verifies_sends: false,
      unstarted: None,
      custom: None,
      creator: CreatorKey::new(),
      node: SetOnce::new(),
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

  /// Marks a router's head before any sender reaches it: its normal sends
  /// track startup buffering atomically until direct routing opens.
  pub(crate) fn mark_routing_head(&self) {
    self.routing.begin_buffering();
  }

  /// Holds incoming messages without scheduling until the parent starts the mailbox.
  pub(crate) fn with_deferred_start(mut self, deferred: bool) -> Self {
    *self.started.get_mut() = !deferred;
    self
  }

  /// Keeps this mailbox from running until [`point`](Self::point), before anybody else
  /// knows it: its creator makes the children of its actor first.
  pub(crate) fn hold_start(&self) {
    self.started.store(false, Ordering::Release);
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

  /// Gives the mailbox the failure catcher of its system.
  pub(crate) fn with_failure_catcher(mut self, catcher: Option<Arc<dyn FailureCatcher>>) -> Self {
    self.failure_catcher = catcher;
    self
  }

  /// Returns what catches a failure of a send to this mailbox, if the system
  /// has a failure catcher.
  pub(crate) fn failure_catcher(&self) -> Option<&dyn FailureCatcher> {
    self.failure_catcher.as_deref()
  }

  /// Puts a normal message on the queue and, when this send wins the
  /// scheduled bit, hands the run to the dispatcher (Pekko's
  /// `dispatcher.dispatch`: `enqueue` then `registerForExecution`).
  ///
  /// Returns `Ok(false)` when the message is queued but the executor refused
  /// the ticket of this send twice ([`MailboxRun::hand_over`]).
  ///
  /// # Errors
  ///
  /// Hands back what [`enqueue`](Self::enqueue) turned away.
  pub(crate) fn send(mailbox: &Arc<Self>, envelope: Envelope) -> Result<Option<SecondRefusal>, Refused> {
    if mailbox.runs_on_calling_thread() {
      let suspended = Self::enqueue_calling_thread(mailbox, envelope)?;
      if suspended {
        return Ok(None);
      }
      return Ok(Self::dispatch_calling_thread(mailbox, false));
    }
    mailbox.enqueue(envelope)?;
    Ok(Self::reserve_for_message(mailbox).and_then(MailboxRun::hand_over))
  }

  /// Queues a normal router message during startup, or returns it for direct
  /// routing once the head has drained its startup work. The flag beside it
  /// is `false` when the message is queued but the executor refused the ticket
  /// of this send twice ([`MailboxRun::hand_over`]).
  pub(crate) fn send_for_routing(
    mailbox: &Arc<Self>,
    buffering: &AtomicBool,
    envelope: Envelope,
  ) -> Result<(Option<Envelope>, Option<SecondRefusal>), Refused> {
    if !buffering.load(Ordering::Acquire)
      || mailbox.empty_routing_queue_at(buffering).is_some_and(|enqueues| mailbox.open_routing_at(buffering, enqueues))
    {
      return if mailbox.is_closed() { Err(Refused::One(envelope)) } else { Ok((Some(envelope), None)) };
    }
    Self::send_after_routing_check(mailbox, buffering, envelope)
  }

  fn send_after_routing_check(
    mailbox: &Arc<Self>,
    buffering: &AtomicBool,
    mut envelope: Envelope,
  ) -> Result<(Option<Envelope>, Option<SecondRefusal>), Refused> {
    let to_route = loop {
      let pointed_before = mailbox.is_pointed();
      let classified = mailbox.queue.classify(envelope);
      match mailbox.routing.try_while_buffering(classified, |classified| {
        mailbox.offer_while_buffering(buffering, classified, pointed_before)
      }) {
        | Err(classified) if mailbox.is_closed() => return Err(Refused::One(classified.into_envelope())),
        | Err(classified) => break Some(classified.into_envelope()),
        | Ok(result) => match result? {
          | Ok(to_route) => break to_route,
          | Err(again) => envelope = again,
        },
      }
    };
    let refusal = if to_route.is_some() { None } else { Self::schedule(mailbox) };
    Ok((to_route, refusal))
  }

  fn offer_while_buffering(
    &self,
    buffering: &AtomicBool,
    classified: ClassifiedEnvelope,
    pointed_before: bool,
  ) -> Result<Result<Option<Envelope>, Envelope>, Refused> {
    if self.is_closed() {
      return Err(Refused::One(classified.into_envelope()));
    }
    if !buffering.load(Ordering::Acquire) {
      return Ok(Ok(Some(classified.into_envelope())));
    }
    match self.offer_classified_inside_buffering(classified, pointed_before) {
      | Offer::Accepted => Ok(Ok(None)),
      | Offer::Closed(refused) | Offer::Full(refused) => Err(Refused::One(refused)),
      | Offer::LateDrained(late) => Err(Refused::Late(late)),
      | Offer::Repointed(again) => Ok(Err(again)),
    }
  }

  /// Puts a system message on its list and, when this send wins the scheduled
  /// bit, hands the run to the dispatcher (Pekko's `systemDispatch`).
  ///
  /// Returns a refusal as [`send`](Self::send) does.
  ///
  /// # Errors
  ///
  /// Hands the message back when [`system_enqueue`](Self::system_enqueue)
  /// does.
  pub(crate) fn system_send(
    mailbox: &Arc<Self>,
    message: SystemMessage,
  ) -> Result<Option<SecondRefusal>, SystemMessage> {
    mailbox.system_enqueue(message)?;
    if mailbox.runs_on_calling_thread() {
      return Ok(Self::dispatch_calling_thread(mailbox, true));
    }
    Ok(Self::schedule(mailbox))
  }

  /// Runs `work` inside calling-thread enqueue admission, waiting while another
  /// thread is gathering suspended queues in [`resume`](Self::resume), while
  /// allowing same-thread reentrant sends both from the resuming context and
  /// from an already-admitted sender context.
  pub(super) fn with_calling_enqueue_admission<R>(&self, work: impl FnOnce() -> R) -> R {
    // The guard below leaves the same queue that it entered.
    let _in_use = self.hold_queue();
    let context = self.queue.calling_context_key();
    if self.queue.is_calling_context_admitted(context) {
      let _guard = CallingEnqueueGuard::enter(&self.calling_enqueues, &self.queue, context);
      return work();
    }
    loop {
      let owner = self.resume_owner.load(Ordering::Acquire);
      if owner != usize::MAX && owner != context {
        hint::spin_loop();
        continue;
      }
      let guard = CallingEnqueueGuard::enter(&self.calling_enqueues, &self.queue, context);
      let owner = self.resume_owner.load(Ordering::SeqCst);
      if owner != usize::MAX && owner != context {
        drop(guard);
        hint::spin_loop();
        continue;
      }
      return work();
    }
  }

  /// Dispatches a calling-thread mailbox on the sending thread, waiting for
  /// `ctd_lock` or any reserved in-flight calling-thread run before returning
  /// (`CallingThreadDispatcher.scala:232-246`, `:286-338`, #2613).
  pub(super) fn dispatch_calling_thread(mailbox: &Arc<Self>, is_system: bool) -> Option<SecondRefusal> {
    // Pairs with `started.store(true, Ordering::Release)` + `fence(SeqCst)`
    // before `gather_other_threads()` in `point()`: a sender that enqueued
    // before `point()` either has its message gathered by the starting thread
    // or observes `is_started() == true` and dispatches it here.
    fence(Ordering::SeqCst);
    let has_runner = mailbox.executor().is_some_and(|executor| executor.has_calling_thread_runner());
    if !has_runner || !mailbox.is_started() || mailbox.is_closed() {
      return if is_system {
        Self::schedule_once(mailbox)
      } else {
        Self::reserve_for_message(mailbox).and_then(MailboxRun::hand_over)
      };
    }
    if !is_system && mailbox.is_suspended() {
      return None;
    }
    let context = mailbox.queue.calling_context_key();
    if mailbox.queue.is_calling_context_admitted(context) {
      return None;
    }
    if mailbox.ctd_lock.is_held_by(context) {
      // A run that has the cell out drains the queue itself, and its scheduled
      // bit refuses a second run. A direct receive (`TestActorRef.receive`)
      // has no such bit: what its handler sends is reserved for the next drive.
      return if mailbox.has_cell() { None } else { Self::schedule_once(mailbox) };
    }
    loop {
      if mailbox.is_closed() || mailbox.reservations.as_ref().is_some_and(|reservations| reservations.is_closed()) {
        return None;
      }
      let owner = mailbox.resume_owner.load(Ordering::Acquire);
      if owner != usize::MAX && owner != context {
        hint::spin_loop();
        continue;
      }
      // Another thread may take the system message this call came for. What
      // waits in this thread's own queue, such as the messages it took over in
      // `build_unstarted_queue`, `point` or `resume`, is still for this thread
      // to handle: `runQueue` takes both once it has the lock
      // (`CallingThreadDispatcher.scala:279-306`, `:331-332`).
      let own_work = !mailbox.is_suspended() && mailbox.queue.has_own_messages();
      let has_work = own_work || (is_system && mailbox.has_system_messages());
      if mailbox.ctd_lock.decision(context, has_work) == CallingThreadLockDecision::Done {
        return None;
      }
      let reserved = if is_system { Self::try_schedule(mailbox) } else { Self::reserve_for_message(mailbox) };
      if let Some(run) = reserved {
        return run.hand_over();
      }
      if mailbox.ctd_lock.is_held_by_other(context) {
        mailbox.ctd_lock.wait_for_release(context);
        continue;
      }
      if mailbox.executor().is_none_or(|executor| executor.has_queued_run_for(mailbox)) {
        return None;
      }
      hint::spin_loop();
    }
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

  /// Puts a system message in front of the list, without a lock.
  ///
  /// # Errors
  ///
  /// Hands the message back when the mailbox is closed. The caller sends it
  /// to dead letters, which answer a `Watch` with a `DeathWatchNotification`
  /// (Pekko's `Mailbox.systemEnqueue`, invariant I12).
  pub(crate) fn system_enqueue(&self, message: SystemMessage) -> Result<(), SystemMessage> {
    self.system.push(message)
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
    if !mailbox.is_started() {
      return None;
    }
    Self::reserve_run(mailbox)
  }

  /// Does what [`try_schedule`](Self::try_schedule) does behind its fence, also for an
  /// actor that has not started: its first run is the one that starts it.
  fn reserve_run(mailbox: &Arc<Self>) -> Option<MailboxRun<C>> {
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
    None
  }

  /// Reserves the mailbox again for the run that is about to end. That may be the first
  /// run, which can end before [`point_and_enqueue_create`](Self::point_and_enqueue_create)
  /// has returned to the parent.
  pub(crate) fn reserve(&self) -> bool {
    self.can_be_scheduled() && self.status.set_as_scheduled()
  }

  // The list of system messages is read before the normal queue, as in Pekko
  // (`Mailbox.scala:255-260`), so a sender that has just put its message there
  // does not ask the queue, which may take a lock. Each is read only when the
  // status leaves it a say: neither for a closed mailbox, and only the list
  // for a suspended one.
  // A set scheduled bit settles the reservation as the `fetch_or` would, as
  // Pekko's `setAsScheduled` reads before its CAS (#2325).
  //
  // The fence puts a sender's enqueue-then-read and a run's clear-then-read in
  // one order. Nothing else does: neither a send to the default queue nor a
  // system message takes a lock. Without the fence each side may miss what the
  // other has just written, and the message stays where nobody takes it. The
  // models `wake_up` and `system_list` of tools/kernel-loom-tests fail then.
  fn can_be_scheduled(&self) -> bool {
    fence(Ordering::SeqCst);
    self.has_run_to_make()
  }

  fn has_run_to_make(&self) -> bool {
    let has_normal = || {
      if self.runs_on_calling_thread() && self.ctd_lock.is_held_by(self.queue.calling_context_key()) {
        self.queue.has_own_messages()
      } else {
        self.queue.has_messages()
      }
    };
    !self.status.is_scheduled() && self.status.can_be_scheduled(has_normal, || self.has_system_messages())
  }

  /// Returns whether the actor has started (Pekko's `RepointableActorRef.isStarted`). Until
  /// then a sender only leaves its message here, as in Pekko's `UnstartedCell`.
  pub(crate) fn is_started(&self) -> bool {
    self.started.load(Ordering::Acquire)
  }

  /// Returns whether the actor has its own cell, for what an actor asks for itself. Its
  /// first run has it before the actor counts as started: Pekko hands the mailbox of the
  /// cell to the executor before `replaceWith` swaps the cell in
  /// (`RepointableActorRef.scala:129-131`).
  pub(crate) fn has_own_cell(&self) -> bool {
    self.is_started() || self.status.is_scheduled()
  }

  // Observe a custom queue without holding any lock. Any in-flight or later
  // enqueue invalidates the observation atomically via `self.routing`.
  fn empty_routing_queue_at(&self, buffering: &AtomicBool) -> Option<u64> {
    if !self.is_started() || !buffering.load(Ordering::Acquire) {
      return None;
    }
    let enqueues = self.routing.snapshot_if_idle()?;
    (!self.has_messages()).then_some(enqueues)
  }

  fn open_routing_at(&self, buffering: &AtomicBool, enqueues: u64) -> bool {
    fence(Ordering::SeqCst);
    if self.is_closed() || self.has_system_messages() || self.status.is_scheduled() {
      return false;
    }
    if !self.routing.try_open_at(enqueues) {
      return false;
    }
    buffering.store(false, Ordering::Release);
    true
  }

  /// Snapshots whether the startup queue is empty before `point_and_enqueue_create`
  /// runs, while keeping `buffering` set until [`finish_routing_open`](Self::finish_routing_open).
  pub(crate) fn prepare_routing_open(&self, buffering: &AtomicBool) -> Option<u64> {
    if !buffering.load(Ordering::Acquire) {
      return None;
    }
    let enqueues = self.routing.snapshot_if_idle()?;
    (!self.has_messages()).then_some(enqueues)
  }

  /// Clears `buffering` after startup succeeds, unless a normal message arrived
  /// or the mailbox closed since `enqueues` was recorded. The head then routes directly,
  /// as Pekko's `RepointableActorRef` swaps in the routed cell once `replaceWith` finds
  /// the unstarted queue empty (`RepointableActorRef.scala:224-250`).
  pub(crate) fn finish_routing_open(&self, buffering: &AtomicBool, enqueues: u64) {
    if self.is_closed() {
      return;
    }
    if self.routing.try_open_at(enqueues) {
      buffering.store(false, Ordering::Release);
    }
  }

  /// Starts an actor that has waited for its parent, unless it has started
  /// already: `register` runs, `Create` goes ahead of the system messages that
  /// have waited, and the actor gets its first run.
  ///
  /// The actor counts as started only once its dispatcher has taken that run. Until
  /// then only this thread hands the mailbox over, and what others send waits in it:
  /// `point` replaces the `UnstartedCell` only after `cell.start()`
  /// (`RepointableActorRef.scala:129-131`). So when `register` or the executor panics
  /// here, or the executor refuses the run, the actor has never started, and no sender
  /// has asked the executor for it (#3873).
  ///
  /// `hand_on` then schedules the mailbox for what has come meanwhile, as `replaceWith`
  /// sends it on to the new cell (`RepointableActorRef.scala:224-250`). A failure there
  /// belongs to those sends and not to the start (`dungeon/Dispatch.scala:172-179`).
  ///
  /// Returns `false` when the dispatcher's executor rejected scheduling the
  /// mailbox twice.
  pub(crate) fn point_and_enqueue_create(mailbox: &Arc<Self>, hand_on: impl FnOnce(&Arc<Self>)) -> bool {
    if mailbox.is_started() {
      return true;
    }
    mailbox.observer.notify_registered();
    if mailbox.runs_on_calling_thread() {
      return Self::start_on_calling_thread(mailbox);
    }
    if !mailbox.put_create() {
      return true;
    }
    if Self::attach(mailbox).is_some() {
      return false;
    }
    mailbox.started.store(true, Ordering::Release);
    hand_on(mailbox);
    true
  }

  /// Does [`point_and_enqueue_create`](Self::point_and_enqueue_create) for a mailbox that
  /// runs on this thread. The actor counts as started before its first run, which this
  /// thread makes at once.
  ///
  /// `resume_owner` is held across `point()` + `attach()`, so another thread's send cannot
  /// overtake gathered startup messages before this starting thread runs them
  /// (`RepointableActorRef.scala:224-250`, `CallingThreadDispatcher.scala:183-191`,
  /// `:279-306`, #2908).
  fn start_on_calling_thread(mailbox: &Arc<Self>) -> bool {
    let _start_guard = mailbox.hold_calling_start();
    if mailbox.point() {
      let start = UnstartOnUnwind(&mailbox.started);
      if Self::attach(mailbox).is_some() {
        return false;
      }
      mem::forget(start);
    }
    true
  }

  /// Keeps the sends of other threads to a calling-thread mailbox waiting while
  /// the caller points and attaches it (`RepointableActorRef.scala:224-250`).
  /// Other mailboxes need no guard.
  pub(crate) fn hold_calling_start(&self) -> Option<ResumeGatherGuard<'_>> {
    self
      .runs_on_calling_thread()
      .then(|| ResumeGatherGuard::enter(&self.resume_owner, self.queue.calling_context_key()))
  }

  // Pekko makes the actor's cell, and with it `Create`, only now too, and then
  // replays what has waited (`RepointableActorRef.scala:112-142`, `:224-250`).
  // Nobody runs the actor yet and only its parent starts it, or the constructor
  // of the system if it is the given guardian. So nobody else takes from the list
  // meanwhile. The mailbox can close under it only when the system is forced to
  // end, which drops what waits here as well.
  pub(crate) fn point(&self) -> bool {
    if self.is_started() || !self.put_create() {
      return false;
    }
    if self.runs_on_calling_thread() {
      // Wait for any sender currently inside `enqueue_calling_thread` before
      // gathering other threads' queues, then publish `started` with a `SeqCst`
      // fence so no message sent before start is missed (#2908).
      while self.calling_enqueues.load(Ordering::SeqCst) > 0 {
        hint::spin_loop();
      }
      self.started.store(true, Ordering::Release);
      fence(Ordering::SeqCst);
      self.queue.gather_other_threads();
    } else {
      self.started.store(true, Ordering::Release);
    }
    true
  }

  /// Puts `Create` ahead of the system messages that wait, and returns whether the mailbox
  /// was still open.
  fn put_create(&self) -> bool {
    self.system.put_back(EarliestFirst::one(SystemMessage::Create { failure: None })).is_ok()
  }

  /// Returns whether a system message waits for the next run (Pekko's
  /// `hasSystemMessages`). One that arrives after the read schedules the
  /// mailbox itself.
  pub(crate) fn has_system_messages(&self) -> bool {
    self.system.holds_value()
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
    let resumed = if self.runs_on_calling_thread() && self.status.suspend_count() == 1 {
      // Serialize other threads' enqueue-and-suspension decision with
      // `gather_other_threads()` + `status.resume()` without holding any lock
      // across user callbacks (`CallingThreadDispatcher.scala:209-218`).
      let _guard = ResumeGatherGuard::enter(&self.resume_owner, self.queue.calling_context_key());
      while self.calling_enqueues.load(Ordering::SeqCst) > 0 {
        hint::spin_loop();
      }
      self.queue.gather_other_threads();
      self.status.resume()
    } else {
      self.status.resume()
    };
    self.observer.resume();
    resumed
  }

  /// Marks a logger queue, whose drained messages flush to the event sink on close.
  pub(crate) fn with_logger_queue(mut self, is_logger_queue: bool) -> Self {
    self.is_logger_queue = is_logger_queue;
    self
  }

  /// Installs the route for envelopes drained from a non-closing queue after
  /// `close()` completes (used by `LoggerQueue` to flush late log events
  /// instead of routing them to dead letters, #2885).
  pub(crate) fn with_late_drain_route(mut self, route: Arc<dyn Fn(Vec<Envelope>) + Send + Sync>) -> Self {
    self.late_drain_route = Some(route);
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

  /// Says whether a queue behind [`MessageQueue`] is this mailbox's own all the same and
  /// runs nothing of the user's when it takes an envelope. An [`OwnQueue`] always is.
  pub(crate) fn with_plain_queue(mut self, has_plain_queue: bool) -> Self {
    if let MailboxQueue::Shared { is_plain, .. } = &mut self.queue {
      *is_plain = has_plain_queue;
    }
    self
  }

  /// The mailbox, run on and attached to the dispatcher `slot` of its system's pools.
  pub(crate) fn with_pool_slot(self, slot: Option<usize>) -> Self {
    self.attached_to(slot, DispatcherPool::attach)
  }

  /// The mailbox, on the pinned dispatcher `slot` of the pools, which is its own
  /// and leaves the pools when it closes (`PinnedDispatcher`).
  pub(crate) fn with_pinned_slot(self, slot: usize) -> Self {
    self.attached_to(Some(slot), DispatcherPool::attach_owner)
  }

  fn attached_to(
    mut self,
    slot: Option<usize>,
    attach: impl FnOnce(&DispatcherPool, usize) -> Option<PoolAttachment>,
  ) -> Self {
    self.pool_slot = slot;
    self.attachment = slot.and_then(|slot| attach(self.executor.upgrade()?.pool()?, slot));
    self
  }

  /// Returns the count of the live work of this mailbox's system.
  pub(crate) fn reservations(&self) -> Option<&Arc<ReservationTracker>> {
    self.reservations.as_ref()
  }

  /// Attaches `actor` to the dispatcher observer before publication (#1750).
  pub(crate) fn attach_observer(&self, actor: &ActorRef) {
    self.observer.attach(self.attachment.as_ref().and_then(PoolAttachment::interceptor), actor);
  }

  /// Returns whether a run goes on the thread that reserves it (#259).
  pub(crate) fn runs_on_calling_thread(&self) -> bool {
    self.limits.runs_on_calling_thread()
  }

  /// Returns the dispatcher with threads that this mailbox runs on. A pinned
  /// mailbox still has it after it has closed (`actor/ActorCell.scala:177`).
  pub(crate) fn dispatcher(&self) -> Option<Arc<LazyDispatcherExecutor>> {
    self.pool_slot.and(self.attachment.as_ref()).and_then(PoolAttachment::dispatcher)
  }

  /// Returns the executor of the system's pools this mailbox runs on.
  pub(crate) fn pool_slot(&self) -> Option<usize> {
    self.pool_slot
  }

  /// Returns whether a front insertion can fail because the queue is full.
  pub(crate) fn has_bounded_deque(&self) -> bool {
    self.has_bounded_deque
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
  fn route_rest(&self, seat: &mut Seat<C>) {
    let rest = seat.take_consumer().map(|consumer| consumer.into_rest()).unwrap_or_default();
    if !rest.is_empty() {
      execution_host::ignore_unwind(|| seat.route_closed_messages(self, rest));
    }
  }

  /// Lends the consumer in `seat` to the mailbox, where a close finds it. A mailbox that
  /// has closed already leaves it in the seat.
  fn lend_consumer(&self, seat: &mut Seat<C>) {
    if let Some(unlent) = seat.take_consumer().and_then(|consumer| self.lent.release(consumer)) {
      seat.put_consumer(unlent);
    }
  }

  /// Takes the consumer back, unless a close has it.
  fn take_consumer_back(&self, seat: &mut Seat<C>) {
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

  pub(crate) fn set_as_idle(&self) {
    self.status.set_as_idle();
  }
}

/// Takes the mark of a start back when the start unwinds.
struct UnstartOnUnwind<'a>(&'a AtomicBool);

impl Drop for UnstartOnUnwind<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}

/// Tracks one calling-thread sender inside `offer_classified` + `is_suspended`,
/// recording its context so nested reentrant sends on the same thread bypass
/// waiting on `resume_owner`.
struct CallingEnqueueGuard<'a> {
  counter: &'a AtomicUsize,
  queue: &'a MailboxQueue,
  context: usize,
}

impl<'a> CallingEnqueueGuard<'a> {
  fn enter(counter: &'a AtomicUsize, queue: &'a MailboxQueue, context: usize) -> Self {
    counter.fetch_add(1, Ordering::SeqCst);
    queue.enter_calling_admission(context);
    Self { counter, queue, context }
  }
}

impl Drop for CallingEnqueueGuard<'_> {
  fn drop(&mut self) {
    self.queue.leave_calling_admission(self.context);
    self.counter.fetch_sub(1, Ordering::Release);
  }
}

/// Announces that `owner` is gathering suspended or starting queues in
/// `Mailbox::resume` / `Mailbox::point_and_enqueue_create`, giving the slot up
/// on return or unwind unless an outer guard of the same owner still holds it.
pub(crate) struct ResumeGatherGuard<'a> {
  slot: &'a AtomicUsize,
  owner: usize,
  is_nested: bool,
}

impl<'a> ResumeGatherGuard<'a> {
  fn enter(slot: &'a AtomicUsize, owner: usize) -> Self {
    let is_nested = slot.swap(owner, Ordering::SeqCst) == owner;
    Self { slot, owner, is_nested }
  }
}

impl Drop for ResumeGatherGuard<'_> {
  fn drop(&mut self) {
    // A run handed to another context may resume the actor while the starting
    // context still holds the slot. Clear only an own entry, so that no guard
    // brings back an owner that has already left. The entry of another owner stays.
    if !self.is_nested {
      match self.slot.compare_exchange(self.owner, usize::MAX, Ordering::SeqCst, Ordering::SeqCst) {
        | Ok(_) | Err(_) => {},
      }
    }
  }
}
