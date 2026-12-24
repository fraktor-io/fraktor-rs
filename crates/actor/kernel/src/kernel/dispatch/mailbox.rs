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
mod next;
mod offer;
mod processing_guard;
mod refused;
mod reservation_tracker;
mod routing_startup;
mod run;
mod run_outcome;
mod run_ref;
mod run_report;
mod status;
mod waiting_run;

use alloc::{boxed::Box, vec::Vec};
use core::{cell::Cell, hint, mem};

use portable_atomic::{fence, AtomicBool, AtomicUsize, Ordering};

use crate::kernel::{
  actor::actor_ref::{ActorRef, CreatorKey},
  dispatch::{
    balancing_dispatcher::BalancingTeam,
    calling_thread::{ManualExecutor, ManualTask},
    message_queue::{ClassifiedEnvelope, MessageQueue, UnstartedQueue},
    pool::PoolAttachment,
    RunLimits, SystemMessage, Throughput,
  },
  executor::children::ActorNode,
  message::Envelope,
  sync::{
    atomic_list::{AtomicList, EarliestFirst},
    Arc, SetOnce, Weak,
  },
};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::PanicPayload;

pub(crate) use acquire_cell::AcquireCell;
pub(crate) use cell::MailboxCell;
pub(crate) use cell_slot::CellSlot;
pub(crate) use close_drain::CloseDrain;
use dispatcher_observer::DispatcherObserver;
pub(crate) use next::Next;
use offer::Offer;
use processing_guard::ProcessingGuard;
pub(crate) use refused::Refused;
pub(crate) use reservation_tracker::ReservationTracker;
use routing_startup::RoutingStartup;
pub(crate) use run::MailboxRun;
pub(crate) use run_outcome::RunOutcome;
pub(crate) use run_ref::RunRef;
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
pub(crate) struct Mailbox<C> {
  status: MailboxStatus,
  /// The run that waits for a thread of the mailbox's executor (#105).
  waiting: WaitingRun,
  processing: AtomicBool,
  started: AtomicBool,
  pub(crate) ctd_lock: super::calling_thread::CallingThreadLock,
  /// Calling-thread context currently running `resume` gather + status transition,
  /// or `usize::MAX` when idle (`CallingThreadDispatcher.scala:209-218`).
  resume_owner: AtomicUsize,
  /// Count of calling-thread senders currently inside `offer_classified` +
  /// `is_suspended` observation.
  calling_enqueues: AtomicUsize,
  /// Lock-free atomic slot owning the actor cell while no run holds it.
  cell: CellSlot<C>,
  /// Lock-free startup cutover state for a router head mailbox.
  routing: RoutingStartup,
  /// Set with `SeqCst` once [`close`](Self::close) has finished its first
  /// queue drain, coordinating late senders on non-closing queues.
  drained: AtomicBool,
  system: AtomicList<SystemMessage>,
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
  /// Catches what a send to this mailbox throws. It never changes, so a sender
  /// reads it without a lock and without a way back to the system.
  failure_catcher: Option<Arc<dyn FailureCatcher>>,
  unstarted: Option<Arc<UnstartedQueue>>,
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
    Self::with_queue(None, queue, None, limits, executor, refused_route)
  }

  fn with_queue(
    cell: Option<Box<C>>,
    queue: Arc<dyn MessageQueue>,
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
      cell: CellSlot::new(cell),
      routing: RoutingStartup::open(),
      drained: AtomicBool::new(false),
      system: AtomicList::new(),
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
      failure_catcher: None,
      unstarted: None,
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
    let failure = self.unstarted.as_ref()?.build_and_move(
      || self.status.is_closed(),
      || self.drained.load(Ordering::SeqCst),
      put,
      refused,
    );
    for _ in 0..moved.get() {
      let Some(run) = self.reserve_teammate() else { break };
      if !self.hand_over(ManualTask::Run(run)) {
        rejected();
      }
    }
    failure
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

  /// Runs the refused route on this (the sender's) thread. The route is
  /// called through the reference the mailbox holds, so a routing clones
  /// no handle and walks no way back.
  pub(crate) fn route_refused(&self, envelope: Envelope) {
    (self.refused_route)(envelope);
  }

  /// Routes every refused envelope in `refused`, attaching `recipient` to each.
  pub(crate) fn route_refused_all(&self, refused: Refused, recipient: &ActorRef) {
    refused.for_each(|envelope| self.route_refused(envelope.with_recipient(recipient.clone())));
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
  /// Hands back what [`enqueue`](Self::enqueue) turned away.
  pub(crate) fn send(mailbox: &Arc<Self>, envelope: Envelope) -> Result<bool, Refused> {
    if mailbox.runs_on_calling_thread() {
      let suspended = Self::enqueue_calling_thread(mailbox, envelope)?;
      if suspended {
        return Ok(true);
      }
      return Ok(Self::dispatch_calling_thread(mailbox, false));
    }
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
  ) -> Result<(Option<Envelope>, bool), Refused> {
    if !buffering.load(Ordering::Acquire)
      || mailbox.empty_routing_queue_at(buffering).is_some_and(|enqueues| mailbox.open_routing_at(buffering, enqueues))
    {
      return if mailbox.is_closed() { Err(Refused::One(envelope)) } else { Ok((Some(envelope), true)) };
    }
    Self::send_after_routing_check(mailbox, buffering, envelope)
  }

  fn send_after_routing_check(
    mailbox: &Arc<Self>,
    buffering: &AtomicBool,
    mut envelope: Envelope,
  ) -> Result<(Option<Envelope>, bool), Refused> {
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
    let dispatched = to_route.is_some() || Self::schedule(mailbox);
    Ok((to_route, dispatched))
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
      | Offer::LateDrained(late) => Err(Refused::from_vec(late)),
      | Offer::Repointed(again) => Ok(Err(again)),
    }
  }

  /// Puts a system message on its list and, when this send wins the scheduled
  /// bit, hands the run to the dispatcher (Pekko's `systemDispatch`).
  ///
  /// Returns `Ok(false)` as [`send`](Self::send) does.
  ///
  /// # Errors
  ///
  /// Hands the message back when [`system_enqueue`](Self::system_enqueue)
  /// does.
  pub(crate) fn system_send(mailbox: &Arc<Self>, message: SystemMessage) -> Result<bool, SystemMessage> {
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
    let context = self.queue.calling_context_key();
    if self.queue.is_calling_context_admitted(context) {
      let _guard = CallingEnqueueGuard::enter(&self.calling_enqueues, &*self.queue, context);
      return work();
    }
    loop {
      let owner = self.resume_owner.load(Ordering::Acquire);
      if owner != usize::MAX && owner != context {
        hint::spin_loop();
        continue;
      }
      let guard = CallingEnqueueGuard::enter(&self.calling_enqueues, &*self.queue, context);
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
  pub(super) fn dispatch_calling_thread(mailbox: &Arc<Self>, is_system: bool) -> bool {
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
        Self::reserve_for_message(mailbox).is_none_or(|run| mailbox.hand_over(ManualTask::Run(run)))
      };
    }
    if !is_system && mailbox.is_suspended() {
      return true;
    }
    let context = mailbox.queue.calling_context_key();
    if mailbox.ctd_lock.is_held_by(context) {
      return true;
    }
    if mailbox.queue.is_calling_context_admitted(context) {
      return true;
    }
    loop {
      if mailbox.is_closed()
        || (!is_system && mailbox.is_suspended())
        || mailbox.reservations.as_ref().is_some_and(|reservations| reservations.is_closed())
      {
        return true;
      }
      if (is_system && !mailbox.has_system_messages()) || (!is_system && !mailbox.queue.has_own_messages()) {
        return true;
      }
      let reserved = if is_system { Self::try_schedule(mailbox) } else { Self::reserve_for_message(mailbox) };
      if let Some(run) = reserved {
        return mailbox.hand_over(ManualTask::Run(run));
      }
      if mailbox.ctd_lock.is_held_by_other(context) {
        mailbox.ctd_lock.wait_for_release(context);
        continue;
      }
      if mailbox.executor().is_none_or(|executor| executor.has_queued_run_for(mailbox)) {
        return true;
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
    // Counted before a run can take the message and count it down.
    let executor =
      if matches!(&message, SystemMessage::DeathWatchNotification { .. }) { self.executor() } else { None };
    if let Some(executor) = &executor {
      executor.inc_pending_dwms();
    }
    let pushed = self.system.push(message);
    if let (Err(_), Some(executor)) = (&pushed, &executor) {
      executor.dec_pending_dwms();
    }
    pushed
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
    self.is_started()
      && !self.status.is_scheduled()
      && self.status.can_be_scheduled(has_normal, || self.has_system_messages())
  }

  /// Returns whether the actor reference has been pointed (Pekko's `RepointableActorRef.isStarted`).
  pub(crate) fn is_started(&self) -> bool {
    self.started.load(Ordering::Acquire)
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

  /// Lets a router head that was pointed with nothing buffered route
  /// directly from now on, as Pekko's `RepointableActorRef` swaps in the
  /// routed cell once `replaceWith` finds the unstarted queue empty
  /// (`RepointableActorRef.scala:224-250`). A head that holds messages keeps
  /// buffering until it has routed them.
  pub(crate) fn open_routing_if_empty(&self, buffering: &AtomicBool) {
    if let Some(enqueues) = self.prepare_routing_open(buffering) {
      self.finish_routing_open(buffering, enqueues);
    }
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
  /// or the mailbox closed since `enqueues` was recorded.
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
  /// When `register` or the executor panics here, the actor has not started, and
  /// what has waited stays where it is: `point` replaces the `UnstartedCell` only
  /// after `cell.start()` (`RepointableActorRef.scala:129-131`).
  ///
  /// Returns `false` when the dispatcher's executor rejected scheduling the
  /// mailbox twice.
  pub(crate) fn point_and_enqueue_create(mailbox: &Arc<Self>) -> bool {
    if mailbox.is_started() {
      return true;
    }
    mailbox.observer.notify_registered();
    if mailbox.point() {
      let start = UnstartOnUnwind(&mailbox.started);
      if !Self::attach(mailbox) {
        return false;
      }
      mem::forget(start);
    }
    true
  }

  // Pekko makes the actor's cell, and with it `Create`, only now too, and then
  // replays what has waited (`RepointableActorRef.scala:112-142`, `:224-250`).
  // Nobody runs the actor yet and only its parent starts it, or the constructor
  // of the system if it is the given guardian. So nobody else takes from the list
  // meanwhile. The mailbox can close under it only when the system is forced to
  // end, which drops what waits here as well.
  pub(crate) fn point(&self) -> bool {
    if self.is_started() || self.system.put_back(EarliestFirst::one(SystemMessage::Create)).is_err() {
      return false;
    }
    self.started.store(true, Ordering::Release);
    if self.runs_on_calling_thread() {
      // Pairs with the `SeqCst` fence before `!mailbox.is_started()` in
      // `dispatch_calling_thread`: any sender that enqueued before `started`
      // became visible returned without waiting; gather those buffered
      // messages into this starting thread's queue before `attach` runs the
      // actor (`RepointableActorRef.scala:224-250`).
      fence(Ordering::SeqCst);
      self.queue.gather_other_threads();
    }
    true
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
  pub(crate) fn acquire_cell_for_run(&self) -> AcquireCell<C> {
    if self.status.is_closed() {
      return AcquireCell::Closed;
    }
    self.cell.acquire()
  }

  /// Returns the actor cell to its atomic slot. If the mailbox closed while
  /// the cell was out, leaves the slot closed and hands the cell back so the
  /// caller drops it.
  pub(crate) fn release_cell(&self, cell: Box<C>) -> Option<Box<C>> {
    self.cell.release(cell)
  }

  /// Returns whether the actor is in its slot.
  pub(crate) fn has_cell(&self) -> bool {
    self.cell.has_cell()
  }

  /// Puts the actor back after a run, or drops it if the mailbox has closed.
  pub(crate) fn put_back_cell(&self, cell: Box<C>) {
    drop(self.release_cell(cell));
  }

  pub(crate) fn set_as_idle(&self) {
    self.status.set_as_idle();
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
  queue: &'a dyn MessageQueue,
  context: usize,
}

impl<'a> CallingEnqueueGuard<'a> {
  fn enter(counter: &'a AtomicUsize, queue: &'a dyn MessageQueue, context: usize) -> Self {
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

/// Announces that `owner` is gathering suspended queues in `Mailbox::resume`,
/// clearing `resume_owner` on return or unwind.
struct ResumeGatherGuard<'a>(&'a AtomicUsize);

impl<'a> ResumeGatherGuard<'a> {
  fn enter(slot: &'a AtomicUsize, owner: usize) -> Self {
    slot.store(owner, Ordering::SeqCst);
    Self(slot)
  }
}

impl Drop for ResumeGatherGuard<'_> {
  fn drop(&mut self) {
    self.0.store(usize::MAX, Ordering::Release);
  }
}
