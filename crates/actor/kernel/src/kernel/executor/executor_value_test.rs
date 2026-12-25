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

use super::*;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::tests::dilated;
use alloc::{format, vec};
use core::time::Duration;

use std::sync::Mutex;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dispatch_settings::{
  MailboxKind, MailboxSemantics, DEFAULT_BOUNDED_MAILBOX_CAPACITY, DEFAULT_MAILBOX_ID,
};
use crate::kernel::actor::error::{ActorCreationError, InvalidActorNameException, StashOverflowException};
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::Actor;
use crate::kernel::actor::FunctionRef;
use crate::kernel::dispatch::{
  mailbox::AcquireCell,
  message_queue::{BoundedQueue, MessageQueue},
};
use crate::kernel::event::EventStreamBus;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::UnwindCatcher;

mod actor_creation_mbt_test;
mod actor_liveness_mbt_test;
#[cfg(all(feature = "test-support", feature = "blocking-api"))]
mod balancing_notice_mbt_test;
mod boundary_turn_mbt_test;
mod boundary_turn_test;
#[cfg(feature = "test-support")]
mod bounded_death_watch_mbt_test;
mod bounded_stash_mbt_test;
mod bubble_walker_mbt_test;
#[cfg(feature = "test-support")]
mod child_announcement_mbt_test;
mod child_creation_test;
#[cfg(feature = "test-support")]
mod child_name_reservation_mbt_test;
mod constructor_children_mbt_test;
mod creation_window_test;
mod deadline_order_test;
mod death_watch_mbt_test;
mod debug_subscriber_failure_mbt_test;
mod direct_run_mbt_test;
mod end_stage_work_test;
mod failure_cause_chain_test;
mod fatal_run_end_mbt_test;
mod fatal_stop_unwind_mbt_test;
mod function_ref_end_mbt_test;
// The traces send from noSender, which only the blocking waits' build offers.
#[cfg(feature = "blocking-api")]
mod function_ref_mbt_test;
mod function_ref_watch_mbt_test;
mod guardian_stop_mbt_test;
mod lock_release_test;
mod mailbox_place_test;
mod non_user_guardian_failure_test;
mod outside_watch_mbt_test;
mod pool_drain_idle_mbt_test;
mod pooled_boundary_delivery_mbt_test;
mod pooled_ticket_test;
mod receive_timeout_mbt_test;
mod reserved_end_waits_mbt_test;
mod reserved_end_waits_test;
mod router_mailbox_selection_mbt_test;
mod run_end_attention_mbt_test;
mod settle_ticket_mbt_test;
mod settle_ticket_test;
mod system_end_waits_mbt_test;
#[cfg(feature = "blocking-api")]
mod temporary_reply_mbt_test;
mod termination_drive_handoff_mbt_test;
mod tick_duration_warning_test;
mod unnamed_child_names_test;
mod user_guardian_watch_test;
mod waiting_run_test;

use crate::kernel::actor::actor_path;
use crate::kernel::actor::actor_system;
use crate::kernel::actor::dispatch_settings::PushTimeout;
use crate::kernel::actor::logging;
use crate::kernel::actor::logging::LoggersSetup;
use crate::kernel::actor::setup;
use crate::kernel::actor::supervision;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::event;
use crate::kernel::executor;
use crate::kernel::executor::CellLocalState;
use crate::kernel::executor::DeathWatch;
use crate::kernel::message;
use crate::kernel::sync;
#[cfg(feature = "test-support")]
use crate::kernel::sync::LockCell;
use alloc::collections::VecDeque;
use core::any::Any;
use core::mem;
use core::slice;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;
use std::eprintln;
use std::panic as std_panic;
use std::sync::atomic;
use std::sync::mpsc;
use std::sync::Barrier;
use std::task;
use std::thread;
use std::thread_local;
#[cfg(feature = "test-support")]
impl Executor {
  /// Draws the identifier of the next actor created at `path` now, so that
  /// actors created before it carry larger identifiers, as when another
  /// thread draws it and reserves the path later (#1952).
  pub(crate) fn draw_actor_id_ahead(&self, path: ActorPath) {
    let id = next_actor_id();
    self.inner.with(|s| s.ids_drawn_ahead.push((path, id)));
    self.has_ids_drawn_ahead.store(true, Ordering::Release);
  }
}

impl CellLocalState {
  pub(crate) fn unlimited() -> Self {
    Self::new((CapacityLimit::Unlimited, CapacityLimit::Unlimited))
  }
}

impl ActorCell {
  pub(crate) fn stash(&self) -> &[(u64, Envelope)] {
    &self.local.stash
  }

  pub(crate) fn stash_mut(&mut self) -> &mut Vec<(u64, Envelope)> {
    &mut self.local.stash
  }

  pub(crate) fn system_stash(&self) -> &VecDeque<SystemMessage> {
    &self.system_stash
  }
}

impl SharedTables {
  /// Returns whether `target` runs a frame: its cell is out of its mailbox
  /// while it handles a message or runs a hook.
  pub(super) fn is_running(&self, target: &ActorRef) -> bool {
    if self.is_local(target) && target.actor_node().is_some_and(|node| node.is_active() && node.activity().runs_frame())
    {
      return true;
    }
    self.has_non_cell_running.load(Ordering::Acquire) && self.inner.with(|s| s.running.contains(&target.key()))
  }

  fn actor_count(&self) -> usize {
    self.root_children.active_count() + self.user_children.active_count() + self.system_children.active_count()
  }

  fn has_parent_entry(&self, parent: &ActorRef) -> bool {
    self.owns(parent) && parent.children_hub().is_some_and(|hub| hub.has_strategy())
  }

  /// Returns whether `watcher` watches `target`, by the table of the actor in
  /// its slot, the per-`FunctionRef` state, or the table of non-cell references.
  pub(crate) fn is_watching(&self, watcher: &ActorRef, target: &ActorRef) -> bool {
    let key = target.watch_key();
    if let Some(mailbox) = watcher.mailbox_endpoint() {
      return mailbox.with_cell_mut(|cell| cell.death_watch_mut().is_watching(&key)).unwrap_or(false);
    }
    if let Some(fn_state) = watcher.function_ref_state() {
      return self.owns(watcher) && fn_state.is_watching_outside(target);
    }
    self.inner.with(|s| {
      s.non_cell_watching
        .iter()
        .any(|entry| &entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target))
    })
  }

  fn put_cell(cell: Box<ActorCell>) {
    let mailbox = Arc::clone(cell.self_ref().mailbox_endpoint().expect("an actor keeps its mailbox"));
    mailbox.put_back_cell(cell);
  }

  fn notify_non_cell_watchers(&self, target: &ActorRef, existence_confirmed: bool, address_terminated: bool) {
    let watched_by = if let Some(watches) = target.guardian_watches() {
      watches.take_watchers()
    } else if let Some(state) = target.function_ref_state() {
      state.take_on_stop().map(|(_, _, watchers)| watchers).unwrap_or_default()
    } else {
      Vec::new()
    };
    self.tell_non_cell_watchers(target, watched_by, existence_confirmed, address_terminated);
  }

  fn queued_to_dead_letters_by_ref(&self, target: &ActorRef) {
    let Some(AcquireCell::Acquired(mut cell)) = self.mailbox_of(target).map(|mailbox| mailbox.acquire_cell_for_run())
    else {
      return;
    };
    self.queued_to_dead_letters(&mut cell);
    Self::put_cell(cell);
  }

  fn capacities_of(&self, owner: &ActorRef) -> (CapacityLimit, CapacityLimit) {
    self
      .mailbox_of(owner)
      .and_then(|mailbox| mailbox.with_cell(ActorCell::capacities))
      .unwrap_or((CapacityLimit::Unlimited, CapacityLimit::Unlimited))
  }

  pub(crate) fn stash(&self, owner: ActorRef, delivery: u64, message: Message, sender: ActorRef) {
    if let Err(error) = self.try_stash(owner, delivery, message, sender) {
      panic!("{error}");
    }
  }

  pub(crate) fn try_stash(
    &self,
    owner: ActorRef,
    delivery: u64,
    message: Message,
    sender: ActorRef,
  ) -> Result<(), StashOverflowException> {
    self
      .mailbox_of(&owner)
      .and_then(|mailbox| {
        mailbox.with_cell_mut(|cell| {
          let (_, stash_capacity) = cell.capacities();
          assert!(
            cell.stash().last().is_none_or(|(last, _)| *last != delivery),
            "Can't stash the same message more than once"
          );
          if !stash_capacity.allows(cell.stash().len()) {
            return Err(StashOverflowException::new(stash_capacity.bound().unwrap_or(0)));
          }
          cell.stash_mut().push((delivery, Envelope::without_recipient(message, sender)));
          Ok(())
        })
      })
      .expect("only an actor with a cell stashes")
  }

  pub(crate) fn unstash_all(&self, owner: &ActorRef, death_watch: &mut DeathWatch) {
    let Some((capacities, stash)) =
      self.mailbox_of(owner).and_then(|mailbox| mailbox.with_cell_mut(|cell| (cell.capacities(), cell.take_stash())))
    else {
      return;
    };
    self.unstash_envelopes(owner, death_watch, capacities, stash);
  }
}
/// The system messages that reached the system queues of the live mailboxes
/// while a test drove the executor, read from the test side between the
/// tasks of the executor's own loop (#958).
///
/// A message that a mailbox takes in the same task that sent it, or that
/// reaches a mailbox already closed, never waits in a queue and is not seen.
/// Nor is an arrival whose `Debug` text equals the message the same task
/// took from the head of that queue: the two look like one that stayed.
struct Arrivals {
  queues: Vec<(ActorRef, Vec<String>)>,
  messages: Vec<(ActorRef, SystemMessage)>,
}

thread_local! {
  static ARRIVALS: core::cell::RefCell<Option<Arrivals>> = const { core::cell::RefCell::new(None) };
}

/// The system messages waiting in each live mailbox, with their `Debug`
/// text, which tells a message that stayed from one that arrived.
fn queued_system_messages(executor: &Executor) -> Vec<(ActorRef, Vec<String>, Vec<SystemMessage>)> {
  let mut mailboxes = Vec::new();
  for guardian in [&executor.root_guardian, executor.user_guardian(), &executor.system_guardian] {
    for actor in executor.collect_branch_actors(guardian) {
      if let Some(mailbox) = actor.mailbox_endpoint() {
        mailboxes.push((actor.clone(), Arc::clone(mailbox)));
      }
    }
  }
  mailboxes
    .into_iter()
    .map(|(target, mailbox)| {
      let messages = mailbox.queued_system_messages();
      let queue = messages.iter().map(|message| format!("{message:?}")).collect();
      (target, queue, messages)
    })
    .collect()
}

/// Adds what arrived since the last look: the tail of each queue that
/// follows what was already there.
pub(super) fn observe_arrivals(executor: &Executor) {
  if ARRIVALS.with_borrow(Option::is_none) {
    return;
  }
  let now = queued_system_messages(executor);
  ARRIVALS.with_borrow_mut(|arrivals| {
    let Some(arrivals) = arrivals else { return };
    for (target, queue, messages) in &now {
      let before: &[String] =
        arrivals.queues.iter().find(|(known, _)| known == target).map_or(&[], |(_, queue)| queue.as_slice());
      let kept =
        (0..=before.len().min(queue.len())).rev().find(|&k| before[before.len() - k..] == queue[..k]).unwrap_or(0);
      for message in &messages[kept..] {
        arrivals.messages.push((target.clone(), message.clone()));
      }
    }
    arrivals.queues = now.into_iter().map(|(target, queue, _)| (target, queue)).collect();
  });
}

/// Starts reading arrivals from what the queues hold now.
pub(super) fn arm_observation(executor: &Executor) {
  let queues = queued_system_messages(executor).into_iter().map(|(target, queue, _)| (target, queue)).collect();
  ARRIVALS.set(Some(Arrivals { queues, messages: Vec::new() }));
}

/// Runs the executor as `Executor::run_until_idle` does, reading the queues
/// after every task.
pub(super) fn observed_drain(executor: &Executor) {
  loop {
    observe_arrivals(executor);
    executor.fire_due_timers();
    let polled = executor.take_one_from_boundary();
    observe_arrivals(executor);
    let Some(task) = ManualExecutor::pop(&executor.manual) else {
      if polled {
        continue;
      }
      return;
    };
    run_popped_task(executor, task);
    observe_arrivals(executor);
  }
}

/// `ActorSystem::run_until_idle`, reading the queues after every task: the
/// scheduler's due work first, then the executor's loop.
pub(super) fn observed_run_until_idle(system: &mut ActorSystem) {
  system.fire_due_scheduler_tasks_for_test();
  Executor::lend(system.executor_for_test(), observed_drain);
}

/// `ActorSystem::run_one`, reading the queues before and after it.
pub(super) fn observed_run_one(system: &mut ActorSystem) -> bool {
  observe_arrivals(system.executor_for_test());
  let delivered = system.run_one();
  observe_arrivals(system.executor_for_test());
  delivered
}

/// Runs a task the test has taken off the list itself.
pub(super) fn run_popped_task(executor: &Executor, task: ReadyTask<ActorCell>) {
  executor.run_task(task, None);
}

/// Runs one task, reading the queues before and after it.
pub(super) fn observed_run_task(executor: &Executor, task: ReadyTask<ActorCell>) {
  observe_arrivals(executor);
  run_popped_task(executor, task);
  observe_arrivals(executor);
}

/// Stops reading and returns what arrived, in the order it was seen.
pub(super) fn take_observation(executor: &Executor) -> Option<Vec<(ActorRef, SystemMessage)>> {
  observe_arrivals(executor);
  ARRIVALS.take().map(|arrivals| arrivals.messages)
}

#[derive(Default)]
struct RecoveryObservations {
  attempts: usize,
  restarts: usize,
  active_recoveries: usize,
  restart_depths: Vec<usize>,
  worker_creations: Vec<bool>,
  workers: Vec<ActorRef>,
  previous_worker_stopped: Vec<bool>,
  duplicate_worker_rejected: Option<bool>,
  child: Option<ActorRef>,
  received: Vec<&'static str>,
  terminated: Vec<ActorRef>,
  events: Vec<(String, String)>,
}

struct RecoveryScope(Arc<Mutex<RecoveryObservations>>);

impl RecoveryScope {
  fn enter(observations: &Arc<Mutex<RecoveryObservations>>) -> Self {
    observations.lock().unwrap().active_recoveries += 1;
    Self(Arc::clone(observations))
  }
}

impl Drop for RecoveryScope {
  fn drop(&mut self) {
    self.0.lock().unwrap().active_recoveries -= 1;
  }
}

struct RecoveryEventSink(Arc<Mutex<RecoveryObservations>>);

impl EventSink for RecoveryEventSink {
  fn publish(&self, event: &dyn logging::LogEvent) {
    let cause = event.cause_name().unwrap_or(logging::Error::NO_CAUSE_NAME);
    self.0.lock().unwrap().events.push((cause.to_string(), event.log_source().to_string()));
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct HealthyChild {
  value: usize,
  values: Arc<Mutex<Vec<(ActorRef, usize)>>>,
}

impl Actor for HealthyChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"increment") => self.value += 1,
      | Some(&"read") => self.values.lock().unwrap().push((context.self_ref(), self.value)),
      | _ => {},
    };
    Ok(())
  }
}

struct Guardian;

struct ControlledClock(Mutex<Duration>);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

#[test]
fn cancelling_a_rebased_scatter_gather_timeout_releases_its_captures() {
  struct ReenterOnDrop {
    executor: Weak<SharedTables>,
    cancelled: Arc<AtomicBool>,
  }

  impl Drop for ReenterOnDrop {
    fn drop(&mut self) {
      if let Some(executor) = self.executor.upgrade() {
        self.cancelled.store(executor.earliest_timer_deadline().is_none(), Ordering::Release);
      }
    }
  }

  let executor = death_watch_executor_with_clock(Arc::new(ControlledClock(Mutex::new(Duration::from_secs(10)))));
  let cancelled = Arc::new(AtomicBool::new(false));
  let capture = Arc::new(ReenterOnDrop { executor: executor.self_shared(), cancelled: cancelled.clone() });
  let captured = Arc::downgrade(&capture);
  let expire = Box::new(move || drop(capture));
  let key = executor.arm_scatter_gather_timeout(Duration::from_secs(5), expire).expect("gather timer starts");

  assert_eq!(executor.earliest_timer_deadline(), Some(Duration::from_secs(15)));
  executor.cancel_scatter_gather_timeout(key);
  assert!(captured.upgrade().is_none(), "cancellation drops the callback captures");
  assert!(cancelled.load(Ordering::Acquire), "a capture can reenter the executor after removal");
}

// #1452: the termination drops a scatter-gather deadline that is not due
// without running it, outside the executor's lock, and a later cancel of it
// still succeeds, so a reply or a stop can end its reply address.
#[test]
fn terminating_the_system_drops_an_undue_gather_timeout_and_its_cancel_still_succeeds() {
  struct ReenterOnDrop {
    executor: Weak<SharedTables>,
    reentered: Arc<AtomicBool>,
  }

  impl Drop for ReenterOnDrop {
    fn drop(&mut self) {
      if let Some(executor) = self.executor.upgrade() {
        self.reentered.store(executor.earliest_timer_deadline().is_none(), Ordering::Release);
      }
    }
  }

  let executor = death_watch_executor_with_clock(Arc::new(ControlledClock(Mutex::new(Duration::from_secs(10)))));
  let reentered = Arc::new(AtomicBool::new(false));
  let ran = Arc::new(AtomicBool::new(false));
  let capture = Arc::new(ReenterOnDrop { executor: executor.self_shared(), reentered: reentered.clone() });
  let captured = Arc::downgrade(&capture);
  let expire = {
    let ran = ran.clone();
    Box::new(move || {
      ran.store(true, Ordering::Release);
      drop(capture);
    })
  };
  let key = executor.arm_scatter_gather_timeout(Duration::from_secs(5), expire).expect("gather timer starts");

  executor.stop_all();

  assert!(!ran.load(Ordering::Acquire), "the termination does not run a deadline that is not due");
  assert!(captured.upgrade().is_none(), "the termination drops the deadline's captures");
  assert!(reentered.load(Ordering::Acquire), "a capture can reenter the executor when it is dropped");
  assert!(executor.cancel_scatter_gather_timeout(key), "cancelling the discarded deadline succeeds");
  assert!(!executor.cancel_scatter_gather_timeout(key), "it succeeds once");
}

/// A boundary that tells the time until it closes, and none after.
struct ClockUntilClose {
  transport: ChannelBoundary,
  closed: AtomicBool,
}

impl ShardBoundary for ClockUntilClose {
  fn monotonic_time(&self) -> Option<Duration> {
    (!self.closed.load(Ordering::Acquire)).then_some(Duration::from_secs(10))
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.closed.store(true, Ordering::Release);
    self.transport.close();
  }
}

#[test]
fn a_discarded_gather_timeout_is_cancelled_without_a_clock() {
  let boundary = Arc::new(ClockUntilClose { transport: ChannelBoundary::new(), closed: AtomicBool::new(false) });
  let address = Address::new("pekko", "ClockUntilClose");
  let root = actor_path::RootActorPath::new(address);
  let executor = Executor::new(ActorPath::from_root(root), boundary.clone());
  let key = executor.arm_scatter_gather_timeout(Duration::from_secs(5), Box::new(|| {})).expect("gather timer starts");

  executor.stop_all();
  assert!(boundary.monotonic_time().is_none(), "the closed boundary tells no time");

  assert!(executor.cancel_scatter_gather_timeout(key), "cancelling the discarded deadline needs no clock");
}

#[test]
fn an_expired_gather_reply_address_releases_the_request() {
  use crate::kernel::routing::{scatter_gather::ScatterGatherReply, scatter_gather::ScatterGatherRequest};

  let clock = Arc::new(ControlledClock(Mutex::new(Duration::from_secs(10))));
  let executor = death_watch_executor_with_clock(clock.clone());
  let request = Arc::new(ScatterGatherRequest::new(executor.dead_letters()));
  let pending = Arc::downgrade(&request);
  let replier =
    ScatterGatherReply::start(&executor.shared_arc(), &request, Duration::from_secs(5), String::from("worker"), "work")
      .unwrap();
  drop(request);

  *clock.0.lock().unwrap() = Duration::from_secs(15);
  executor.fire_due_timers();
  assert!(executor.earliest_timer_deadline().is_none(), "the deadline ran");
  assert!(pending.upgrade().is_none(), "the expired reply address no longer holds the request");
  drop(replier);
}

#[test]
fn a_gather_piped_twice_answers_only_the_first_sender() {
  use crate::kernel::routing::scatter_gather::ScatterGatherRequest;

  let executor = death_watch_executor();
  let replies = Arc::new(Mutex::new(Vec::new()));
  let sender = |name: &'static str| {
    let replies = replies.clone();
    executor.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
      replies.lock().unwrap().push((name, message.downcast_ref::<&'static str>().copied()));
    })
  };
  let waiting = ScatterGatherRequest::new(executor.dead_letters());
  waiting.pipe_to(sender("first"));
  waiting.pipe_to(sender("second"));
  waiting.complete(Message::new("result"));
  let completed = ScatterGatherRequest::new(executor.dead_letters());
  completed.complete(Message::new("early"));
  completed.pipe_to(sender("third"));
  completed.pipe_to(sender("fourth"));

  assert_eq!(*replies.lock().unwrap(), vec![("first", Some("result")), ("third", Some("early"))]);
}

// Pekko's `PromiseActorRef.stop` completes the ask with
// `ActorKilledException("Stopped")` (`pattern/AskSupport.scala` L654-678), and
// ScatterGatherFirstCompleted pipes that failure to the asker (#772).
#[test]
fn stopping_a_gather_reply_address_fails_the_ask_as_stopped_once() {
  use crate::kernel::actor::error::ActorKilledException;
  use crate::kernel::actor::Status;
  use crate::kernel::dispatch::SystemMessage;
  use crate::kernel::routing::{scatter_gather::ScatterGatherReply, scatter_gather::ScatterGatherRequest};

  let executor = death_watch_executor_with_clock(Arc::new(ControlledClock(Mutex::new(Duration::from_secs(10)))));
  let replies = Arc::new(Mutex::new(Vec::new()));
  let asker = executor.function_ref("asker", {
    let replies = replies.clone();
    move |_: Option<&ActorRef>, message: Message| replies.lock().unwrap().push(message)
  });
  let request = Arc::new(ScatterGatherRequest::new(executor.dead_letters()));
  let within = Duration::from_secs(5);
  let replier =
    ScatterGatherReply::start(&executor.shared_arc(), &request, within, String::from("worker"), "work").unwrap();
  request.pipe_to(asker);
  let pending = Arc::downgrade(&request);
  drop(request);

  drop(replier.send_system_message(SystemMessage::Terminate));
  assert!(executor.earliest_timer_deadline().is_none(), "stopping removed the timer");
  assert!(pending.upgrade().is_none(), "the stopped reply address no longer holds the request");
  drop(replier.send_system_message(SystemMessage::Terminate));
  replier.tell("late", executor.dead_letters());

  let replies = mem::take(&mut *replies.lock().unwrap());
  assert_eq!(replies.len(), 1, "the asker is answered once");
  let cause = replies[0].downcast_ref::<Status>().and_then(Status::cause).expect("the ask fails");
  assert_eq!(cause.downcast_ref::<ActorKilledException>().map(ActorKilledException::message), Some("Stopped"));
}

mod initialization_restart_window {
  use super::*;
  use crate::kernel::actor::supervision::{RestartLimit, RestartWindow};

  struct Worker {
    clock: Arc<ControlledClock>,
    cleanup_time: Duration,
  }

  impl Actor for Worker {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      *self.clock.0.lock().unwrap() += self.cleanup_time;
      Ok(())
    }
  }

  #[derive(Default)]
  struct Observations {
    attempts: Vec<ActorRef>,
    worker: Option<ActorRef>,
    received: Vec<ActorRef>,
    terminated: Vec<ActorRef>,
  }

  struct Employee {
    clock: Arc<ControlledClock>,
    cleanup_time: Duration,
    observed: Arc<Mutex<Observations>>,
  }

  impl Actor for Employee {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let attempt = {
        let mut observed = self.observed.lock().unwrap();
        observed.attempts.push(context.self_ref());
        observed.attempts.len()
      };
      if attempt == 1 {
        let clock = self.clock.clone();
        let cleanup_time = self.cleanup_time;
        let worker = context.actor_of(Props::new(move || Worker { clock: clock.clone(), cleanup_time }), "worker");
        self.observed.lock().unwrap().worker = Some(worker.expect("worker starts"));
        *self.clock.0.lock().unwrap() = Duration::from_millis(100);
      }
      assert!(attempt > 2, "initialization fails twice");
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.observed.lock().unwrap().received.push(context.self_ref());
      Ok(())
    }
  }

  struct Parent {
    props: Props,
    strategy: SupervisorStrategy,
    child: Arc<Mutex<Option<ActorRef>>>,
  }

  impl Actor for Parent {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      *self.child.lock().unwrap() = Some(context.actor_of(self.props.clone(), "employee").expect("employee starts"));
      Ok(())
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      self.strategy.clone()
    }
  }

  fn run(cleanup_millis: u64, expected_attempts: usize, stopped: bool) {
    let observed = Arc::new(Mutex::new(Observations::default()));
    let clock = Arc::new(ControlledClock(Mutex::new(Duration::ZERO)));
    let props = Props::new({
      let observed = observed.clone();
      let clock = clock.clone();
      move || Employee {
        clock: clock.clone(),
        cleanup_time: Duration::from_millis(cleanup_millis),
        observed: observed.clone(),
      }
    });
    let notices = observed.clone();
    let strategy = SupervisorStrategy::one_for_one_with_window(
      RestartLimit::new(1),
      RestartWindow::Within(Duration::from_millis(10)),
    )
    .with_decider(|_, _| Directive::Restart)
    .with_child_terminated(move |_, child, _| notices.lock().unwrap().terminated.push(child.clone()));
    let child = Arc::new(Mutex::new(None));
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "InitializationWindow",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let parent = system.actor_of(Props::new({
      let child = child.clone();
      move || Parent { props: props.clone(), strategy: strategy.clone(), child: child.clone() }
    }));
    parent.tell("start", system.dead_letters());
    system.run_until_idle();
    let child = child.lock().unwrap().clone().expect("same employee handle returned");
    let worker = observed.lock().unwrap().worker.clone().expect("first attempt created worker");
    assert!(system.is_actor_terminated(&worker));
    assert_eq!(clock.monotonic(), Duration::from_millis(100 + cleanup_millis));
    assert_eq!(system.is_actor_terminated(&child), stopped);
    child.tell("ping", parent);
    system.run_until_idle();
    let observed = observed.lock().unwrap();
    assert_eq!(observed.attempts.len(), expected_attempts);
    assert!(observed.attempts.iter().all(|attempt| attempt == &child));
    assert_eq!(observed.received, if stopped { Vec::new() } else { alloc::vec![child.clone()] });
    assert_eq!(observed.terminated, if stopped { alloc::vec![child] } else { Vec::new() });
  }

  #[test]
  fn cleanup_past_the_window_allows_the_same_child_to_finish_initializing() {
    run(11, 3, false);
  }

  #[test]
  fn cleanup_at_the_inclusive_boundary_stops_the_same_child() {
    run(10, 2, true);
  }
}

impl Actor for Guardian {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Regression (review of PR #230): the dead letters handler used to
/// capture its own handle strongly, cycling handle -> boundary ->
/// handler -> handle, so dropping an executor leaked the boundary, the
/// handler, and the shared routing state.
#[test]
fn dropping_the_executor_releases_the_dead_letters_boundary() {
  let executor = death_watch_executor();
  let boundary = Arc::downgrade(executor.dead_letters().boundary().expect("dead letters posts to a boundary"));
  drop(executor);
  assert!(boundary.upgrade().is_none(), "the dead letters handle must not keep its own boundary alive");
}

/// The scheduler's log of the close tasks names the executor that owns the
/// scheduler, so it must hold the executor weakly (#1211).
#[test]
fn dropping_the_executor_releases_its_tables_despite_the_scheduler_log() {
  let executor = death_watch_executor();
  let shared = executor.self_shared();
  drop(executor);
  assert!(shared.upgrade().is_none(), "the scheduler's log must not keep the executor alive");
}

fn death_watch_executor() -> Executor {
  let address = Address::new("pekko", "DeathWatch");
  let root = actor_path::RootActorPath::new(address);
  Executor::new(ActorPath::from_root(root), Arc::new(ChannelBoundary::new()))
}

fn death_watch_executor_with_clock(clock: Arc<dyn Clock>) -> Arc<Executor> {
  let boundary = Arc::new(ChannelBoundary::new());
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock));
  let parts = SystemParts::new("DeathWatch", &(boundary.clone() as Arc<dyn ShardBoundary>), &setup, None);
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "DeathWatch")));
  Arc::new_cyclic(|self_handle| {
    Executor::new_for_system(
      root,
      boundary,
      parts,
      None,
      FatalErrorSettings::defaults(),
      &setup,
      None,
      self_handle.clone(),
      None,
    )
  })
}

/// An executor of the system `name` that catches the panics of its actors.
fn catching_executor(name: &str) -> Executor {
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", name)));
  let catcher: Arc<dyn FailureCatcher> = Arc::new(UnwindCatcher);
  let (scheduler, fatal) = (SchedulerSettings::defaults(), FatalErrorSettings::defaults());
  Executor::new_with_scheduler(root, Arc::new(ChannelBoundary::new()), scheduler, Some(catcher), fatal, false)
}

fn catching_executor_with_clock(name: &str, clock: Arc<dyn Clock>) -> Arc<Executor> {
  let boundary = Arc::new(ChannelBoundary::new());
  let catcher: Arc<dyn FailureCatcher> = Arc::new(UnwindCatcher);
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock));
  let parts = SystemParts::new(name, &(boundary.clone() as Arc<dyn ShardBoundary>), &setup, Some(catcher.clone()));
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", name)));
  Arc::new_cyclic(|self_handle| {
    Executor::new_for_system(
      root,
      boundary,
      parts,
      Some(catcher),
      FatalErrorSettings::defaults(),
      &setup,
      None,
      self_handle.clone(),
      None,
    )
  })
}

#[test]
fn stopping_a_function_watcher_releases_its_cross_system_target_once() {
  for stop_all in [false, true] {
    let owner = death_watch_executor();
    let other = death_watch_executor();
    let parent = owner.try_spawn_user(Props::empty(), None).unwrap();
    let function = owner.add_function_ref(&parent, |_, _| {});
    let watcher = function.as_actor_ref();
    let boundary = Arc::downgrade(watcher.boundary().unwrap());
    let commands = Arc::new(Mutex::new(Vec::new()));
    let owner_weak = owner.self_shared();
    let seen = commands.clone();
    let target = next_actor_ref(other.root.with_child("target"), other.boundary.clone()).with_system_route(Arc::new(
      move |message, _| match message {
        | SystemMessage::Watch { .. } => seen.lock().unwrap().push("watch"),
        | SystemMessage::Unwatch { watchee, watcher } => {
          assert!(!owner_weak.upgrade().unwrap().is_watching(&watcher, &watchee));
          seen.lock().unwrap().push("unwatch");
        },
        | _ => {},
      },
    ));

    other.watch(&watcher, &target);
    assert!(!owner.is_watching(&watcher, &target), "external watch on an actor's FunctionRef is refused (#2624)");
    owner.function_ref_watch(&function, &target);
    assert!(owner.function_ref_is_watching(&function, &target));
    commands.lock().unwrap().clear();

    if stop_all {
      owner.stop_all();
    } else {
      owner.remove_function_ref(&parent, &function);
    }
    assert_eq!(*commands.lock().unwrap(), ["unwatch"], "stopping sends Unwatch for the function ref watch");
    commands.lock().unwrap().clear();

    // After stop, FunctionRef::watch still sends Watch as in Pekko (#2624).
    owner.function_ref_watch(&function, &target);
    assert_eq!(*commands.lock().unwrap(), ["watch"], "a stopped FunctionRef still sends Watch");
    commands.lock().unwrap().clear();

    // An explicit unwatch is the caller's request and sends its own Unwatch,
    // as Pekko's FunctionRef.unwatch does whether or not a watch was held.
    owner.function_ref_unwatch(&function, &target);
    assert_eq!(*commands.lock().unwrap(), ["unwatch"]);

    drop(watcher);
    drop(function);
    assert!(boundary.upgrade().is_none());
  }
}

#[test]
fn refused_function_registration_leaves_no_name_counter_for_a_finished_parent() {
  let mut system = ActorSystem::new("ClosedFunctionRegistrationNames", Arc::new(ChannelBoundary::new()));
  let parent = system.actor_of(Props::new(|| Guardian));
  system.run_until_idle();
  system.stop(&parent);
  system.run_until_idle();
  assert!(parent.is_terminated());

  let result = system.downgrade().try_add_function_ref(&parent, "refused", |_, _| {});
  assert!(result.is_none());
  assert!(parent.children_hub().is_some_and(|hub| !hub.has_strategy() && hub.snapshot_function_refs().is_empty()));
}

#[test]
fn a_live_function_ref_from_another_system_watches_through_this_system() {
  let owner = death_watch_executor();
  let other = death_watch_executor();
  let parent = owner.try_spawn_user(Props::empty(), None).unwrap();
  let function = owner.add_function_ref(&parent, |_, _| {});
  let commands = Arc::new(Mutex::new(Vec::new()));
  let seen = commands.clone();
  let third = death_watch_executor();
  let remote = next_actor_ref(third.root.with_child("remote"), third.boundary.clone()).with_system_route(Arc::new(
    move |message, _| {
      if matches!(message, SystemMessage::Watch { .. }) {
        seen.lock().unwrap().push("watch");
      }
    },
  ));
  let local = other.try_spawn_user(Props::empty(), None).unwrap();

  other.function_ref_watch(&function, &local);
  other.function_ref_watch(&function, &remote);

  assert!(other.function_ref_is_watching(&function, &local), "a live target of this system is watched");
  assert!(other.function_ref_is_watching(&function, &remote), "a target of a third system is watched");
  assert!(
    owner.function_ref_is_watching(&function, &local) && owner.function_ref_is_watching(&function, &remote),
    "the registrations live on the watcher's own system"
  );
  assert_eq!(*commands.lock().unwrap(), ["watch"]);
}

#[test]
fn a_detached_watch_survives_an_old_reference_termination_with_the_same_uid() {
  let executor = death_watch_executor();
  let old = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let watcher = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.stop(&old);
  // The actor stops in its own run (Pekko's `Terminate`).
  executor.run_until_idle();
  let detached = executor.stopped_noop_ref(&old);
  assert_eq!(detached, old);
  executor.watch(&watcher, &detached);
  executor.run_until_idle();

  assert!(executor.is_watching(&watcher, &detached));
  executor.notify_non_cell_watchers(&old, true, false);
  assert_eq!(executor.queued_notices.load(Ordering::Relaxed), 0);
  assert!(executor.is_watching(&watcher, &detached));

  executor.unwatch(&watcher, &detached);
  executor.run_until_idle();
  assert!(!executor.is_watching(&watcher, &detached));
}

#[test]
fn a_refused_termination_notice_is_counted_only_after_acceptance() {
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
  use crate::kernel::actor::dispatch_settings::MailboxDefinition;
  use crate::kernel::event::EventClass;

  let executor = death_watch_executor();
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-one", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
  executor.set_dispatch_settings(settings);
  let watcher = executor.try_spawn_user(Props::new(|| Guardian).with_dispatcher("bounded-one"), None).unwrap();
  let watchee = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();

  let bus = EventStreamBus::new();
  executor.set_dead_letter_bus(bus.downgrade());
  let rejected = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&rejected);
  let subscriber = executor.function_ref("refusedNotices", move |_: Option<&ActorRef>, message: Message| {
    if let Some(notice) =
      message.downcast_ref::<SuppressedDeadLetter>().and_then(|letter| letter.message().downcast_ref::<Terminated>())
    {
      observed.lock().unwrap().push(notice.target().clone());
    }
  });
  bus.subscribe(Some(subscriber), EventClass::of::<SuppressedDeadLetter>());

  let value = Arc::new(());
  let retained = Arc::downgrade(&value);
  executor.watch_with(&watcher, &watchee, value);
  executor.run_until_idle();
  executor.stop(&watchee);
  watcher.tell("filler", watcher.clone());
  executor.run_until_idle();

  assert_eq!(rejected.lock().unwrap().as_slice(), core::slice::from_ref(&watchee));
  assert_eq!(executor.manual.pending_dwms(), 0);
  assert!(retained.upgrade().is_some(), "the refused value must still be available for a rewatch");
  assert_eq!(executor.queued_notices.load(Ordering::Relaxed), 0, "a refusal has no notice to deliver");

  let mailbox = executor.mailbox_of(&watcher).unwrap();
  assert!(mailbox.suspend());
  executor.watch_with(&watcher, &watchee, "NEW");
  executor.run_until_idle();
  assert_eq!(executor.queued_notices.load(Ordering::Relaxed), 1);
  assert!(retained.upgrade().is_some());

  assert!(mailbox.resume());
  Mailbox::schedule(&mailbox);
  executor.run_until_idle();
  assert_eq!(executor.queued_notices.load(Ordering::Relaxed), 0);
  assert!(retained.upgrade().is_none());
}

mod death_watch_delivery_order {
  #[cfg(feature = "test-support")]
  use super::*;
  #[cfg(feature = "test-support")]
  use crate::kernel::actor::actor_system::WeakActorSystem;
  #[cfg(feature = "test-support")]
  use fraktor_actor_port::WakeSignal;

  #[cfg(feature = "test-support")]
  struct ReenterOnNotify {
    inner: Arc<dyn WakeSignal>,
    next: Mutex<Option<WeakActorSystem>>,
  }

  #[cfg(feature = "test-support")]
  impl WakeSignal for ReenterOnNotify {
    fn notify(&self) {
      self.inner.notify();
      let system = self.next.lock().unwrap().take();
      if let Some(system) = system {
        assert!(system.run_one(), "the reentrant run must deliver the notice");
      }
    }

    fn wait(&self, max: Duration) -> bool {
      self.inner.wait(max)
    }
  }

  #[cfg(feature = "test-support")]
  pub(super) struct ObservedBoundary {
    channel: ChannelBoundary,
    polls: AtomicUsize,
    signal: Arc<ReenterOnNotify>,
  }

  #[cfg(feature = "test-support")]
  impl ObservedBoundary {
    pub(super) fn new() -> Self {
      let channel = ChannelBoundary::new();
      let signal = Arc::new(ReenterOnNotify { inner: channel.wake_signal().unwrap(), next: Mutex::new(None) });
      Self { channel, polls: AtomicUsize::new(0), signal }
    }

    pub(super) fn reenter_on_next_schedule(&self, system: WeakActorSystem) {
      *self.signal.next.lock().unwrap() = Some(system);
    }
  }

  #[cfg(feature = "test-support")]
  impl ShardBoundary for ObservedBoundary {
    fn post(&self, envelope: Envelope) {
      self.channel.post(envelope);
    }

    fn poll(&self) -> Option<Envelope> {
      self.polls.fetch_add(1, Ordering::Relaxed);
      self.channel.poll()
    }

    fn poll_within(&self, max: Duration) -> Option<Envelope> {
      self.channel.poll_within(max)
    }

    fn has_pending(&self) -> bool {
      self.channel.has_pending()
    }

    fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
      Some(self.signal.clone())
    }

    fn close(&self) {
      self.channel.close();
    }
  }

  #[cfg(feature = "test-support")]
  pub(super) struct RecordsMessages(pub(super) Arc<spin::Mutex<Vec<&'static str>>>);

  #[cfg(feature = "test-support")]
  impl Actor for RecordsMessages {
    fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      self.0.lock().push(*message.downcast_ref::<&'static str>().unwrap());
      Ok(())
    }
  }

  #[cfg(feature = "test-support")]
  pub(super) fn queue_watch_for_direct_receive<M: Any + Send + Sync + PartialEq>(
    executor: &Executor,
    watcher: &ActorRef,
    watchee: &ActorRef,
    value: M,
  ) {
    let handle = ActorHandle::new();
    handle.set_dispatcher_kind(Some(DispatcherKind::CallingThread));
    drop(executor.mailbox_of(watcher).unwrap().attach_handle(handle));
    executor.watch_with(watcher, watchee, value);

    // Let the direct receive drain the queued system message instead of the reserved run.
    let mailbox = executor.mailbox_of(watcher).unwrap();
    let runs = executor.manual.take_runs_of(&mailbox);
    assert_eq!(runs.len(), 1);
    drop(runs);
    mailbox.set_as_idle();
    assert!(executor.manual.is_empty());
  }

  #[cfg(feature = "test-support")]
  #[test]
  fn a_calling_thread_notice_can_run_on_the_schedule_signal() {
    let boundary = Arc::new(ObservedBoundary::new());
    let mut system = ActorSystem::with_failure_catcher("DeathWatchWake", boundary.clone(), Arc::new(UnwindCatcher));
    let received = Arc::new(spin::Mutex::new(Vec::new()));
    let log = Arc::clone(&received);
    let watcher = system.actor_of(Props::new(move || RecordsMessages(Arc::clone(&log))));
    let watchee = system.actor_of(Props::new(|| Guardian));
    system.run_until_idle();
    system.stop(&watchee);
    system.run_until_idle();
    Executor::lend(system.executor_for_test(), |executor| {
      queue_watch_for_direct_receive(executor, &watcher, &watchee, "notice");
    });

    let weak = system.downgrade();
    boundary.reenter_on_next_schedule(weak.clone());
    assert!(matches!(
      weak.receive_directly(&watcher, Message::new("direct"), system.dead_letters()),
      RunOutcome::Completed
    ));
    assert_eq!(*received.lock(), ["direct", "notice"]);
    assert!(!weak.run_one());
  }
}

#[test]
fn unstash_all_recounts_terminated_notices_without_double_counting_duplicates() {
  let executor = death_watch_executor();
  let owner = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let watchee_a = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let watchee_b = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();

  let mut death_watch = DeathWatch::new();
  let notice_a = Terminated::new(watchee_a.clone(), true, false);
  executor.stash(owner.clone(), 1, Message::new(notice_a.clone()), watchee_a.clone());
  executor.stash(owner.clone(), 2, Message::new(notice_a), watchee_a);
  executor.unstash_all(&owner, &mut death_watch);
  assert_eq!(
    executor.queued_notices.load(Ordering::Relaxed),
    1,
    "duplicate stashed Terminated for one target must count once"
  );

  let notice_b = Terminated::new(watchee_b.clone(), true, false);
  executor.stash(owner.clone(), 3, Message::new(notice_b), watchee_b);
  executor.unstash_all(&owner, &mut death_watch);
  assert_eq!(
    executor.queued_notices.load(Ordering::Relaxed),
    2,
    "distinct stashed Terminated must increment queued_notices"
  );

  // Once the mailbox is closed, send_first refuses the unstashed envelopes and
  // neither death_watch nor queued_notices may record them.
  let watchee_c = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();
  let drain = executor.mailbox_of(&owner).unwrap().close();
  let capacities = drain.cell.expect("parked cell drained on close").capacities();
  let notice_c = Terminated::new(watchee_c.clone(), true, false);
  executor.unstash_envelopes(
    &owner,
    &mut death_watch,
    capacities,
    vec![(4, Envelope::without_recipient(Message::new(notice_c), watchee_c.clone()))],
  );
  assert_eq!(
    executor.queued_notices.load(Ordering::Relaxed),
    2,
    "refused unstash on a closed mailbox must not increment queued_notices"
  );
  assert!(death_watch.take_terminated(&watchee_c.watch_key()).is_none());
}

#[test]
fn unstash_all_accounts_for_partially_enqueued_terminated_when_reentrant_dead_letter_subscriber_fills_slot() {
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
  use crate::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition};
  use crate::kernel::event::EventClass;

  let executor = death_watch_executor();
  let bus = EventStreamBus::new();
  executor.set_dead_letter_bus(bus.downgrade());
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded2", MailboxDefinition::bounded(2, 5).with_push_timeout(PushTimeout::ZERO));
  executor.set_dispatch_settings(settings);

  let owner = executor.try_spawn_user(Props::new(|| Guardian).with_dispatcher("bounded2"), None).unwrap();
  let watchee_a = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let watchee_b = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();

  let target_for_subscriber = owner.clone();
  let reentrant_filler = executor.function_ref("reentrantFiller", move |_: Option<&ActorRef>, message: Message| {
    if let Some(dead) = message.downcast_ref::<DeadLetter>() {
      if dead.message().downcast_ref::<&'static str>() == Some(&"overflow-trigger") {
        target_for_subscriber.tell("filler", target_for_subscriber.clone());
      }
    }
  });
  bus.subscribe(Some(reentrant_filler), EventClass::of::<DeadLetter>());

  let suppressed: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let suppressed_sink = Arc::clone(&suppressed);
  let suppressed_collector =
    executor.function_ref("suppressedCollector", move |_: Option<&ActorRef>, message: Message| {
      if let Some(dead) = message.downcast_ref::<SuppressedDeadLetter>() {
        if let Some(notice) = dead.message().downcast_ref::<Terminated>() {
          suppressed_sink.lock().unwrap().push(notice.target().clone());
        }
      }
    });
  bus.subscribe(Some(suppressed_collector), EventClass::of::<SuppressedDeadLetter>());

  let mut death_watch = DeathWatch::new();
  let notice_a = Terminated::new(watchee_a.clone(), true, false);
  let notice_b = Terminated::new(watchee_b.clone(), true, false);
  executor.stash(owner.clone(), 1, Message::new("overflow-trigger"), owner.clone());
  executor.stash(owner.clone(), 2, Message::new(notice_a), watchee_a.clone());
  executor.stash(owner.clone(), 3, Message::new(notice_b), watchee_b.clone());

  executor.unstash_all(&owner, &mut death_watch);

  assert_eq!(
    executor.queued_notices.load(Ordering::Relaxed),
    1,
    "only the accepted Terminated increments queued_notices"
  );
  assert!(
    death_watch.take_terminated(&watchee_b.watch_key()).is_some(),
    "accepted Terminated(watchee_b) must be queued in death_watch"
  );
  assert!(
    death_watch.take_terminated(&watchee_a.watch_key()).is_some_and(|notice| !notice.is_queued()),
    "overflowed Terminated(watchee_a) keeps a registration without a queued delivery"
  );
  assert_eq!(
    *suppressed.lock().unwrap(),
    std::vec![watchee_a],
    "refused Terminated(watchee_a) must be routed to SuppressedDeadLetter"
  );
  assert_eq!(executor.mailbox_of(&owner).unwrap().number_of_messages(), 2);
}

#[test]
fn unstash_counts_terminated_accepted_by_a_custom_deque_that_refuses_the_newest() {
  use crate::kernel::actor::dispatch_settings::MailboxDefinition;
  use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueueFactory};

  struct NewestRefusingQueue(BoundedQueue);

  impl MessageQueue for NewestRefusingQueue {
    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
      self.0.enqueue_classified(envelope)
    }

    fn enqueue_first(&self, mut envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
      let room = usize::from(!self.0.has_messages());
      let mut refused = envelopes.split_off(envelopes.len().min(room));
      if let Err(remaining) = self.0.enqueue_first(envelopes) {
        refused.extend(remaining);
      }
      if refused.is_empty() {
        Ok(())
      } else {
        Err(refused)
      }
    }

    fn dequeue(&self) -> Option<Envelope> {
      self.0.dequeue()
    }

    fn has_messages(&self) -> bool {
      self.0.has_messages()
    }

    fn number_of_messages(&self) -> usize {
      self.0.number_of_messages()
    }

    fn drain(&self) -> Vec<Envelope> {
      self.0.drain()
    }
  }

  struct NewestRefusingFactory;

  impl MessageQueueFactory for NewestRefusingFactory {
    fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
      Arc::new(NewestRefusingQueue(BoundedQueue::new(1, locks)))
    }
  }

  let executor = death_watch_executor();
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("newest-refusing", MailboxDefinition::new(None, None)).set_mailbox_kind(
    "newest-refusing",
    MailboxKind::Custom(Arc::new(NewestRefusingFactory), MailboxSemantics::BoundedDeque),
  );
  executor.set_dispatch_settings(settings);
  let owner = executor.try_spawn_user(Props::new(|| Guardian).with_mailbox("newest-refusing"), None).unwrap();
  let oldest = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let newest = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();

  for (delivery, watchee) in [(1, &oldest), (2, &newest)] {
    let notice = Terminated::new(watchee.clone(), true, false);
    executor.stash(owner.clone(), delivery, Message::new(notice), watchee.clone());
  }
  let mut death_watch = DeathWatch::new();
  executor.unstash_all(&owner, &mut death_watch);

  assert!(death_watch.take_terminated(&oldest.watch_key()).is_some_and(|notice| notice.is_queued()));
  assert!(death_watch.take_terminated(&newest.watch_key()).is_some_and(|notice| !notice.is_queued()));
  assert_eq!(executor.queued_notices.load(Ordering::Relaxed), 1);
}

#[test]
fn enqueue_accounts_for_a_death_watch_notification_before_a_run_can_take_it() {
  let executor = death_watch_executor();
  let watcher = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let watchee = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let mailbox = executor.mailbox_of(&watcher).unwrap();
  mailbox
    .system_enqueue(SystemMessage::DeathWatchNotification {
      actor: watchee,
      existence_confirmed: true,
      address_terminated: false,
    })
    .unwrap();
  assert_eq!(executor.manual.pending_dwms(), 1, "the published notice must already be counted");
}

#[test]
fn closed_mailbox_drains_pending_death_watch_notifications_without_leaking_or_underflowing() {
  let executor = death_watch_executor();
  let watcher_batch = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let watcher_close = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let live_watcher = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let watchee = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();
  assert_eq!(executor.manual.pending_dwms(), 0);

  // Path 1: Terminate precedes a DeathWatchNotification in the same system batch,
  // so finish_terminate closes the mailbox and the batch tail routes through
  // ActorCell::route_closed_system_message.
  executor.stop(&watcher_batch);
  executor.send_system_message(
    &watcher_batch,
    SystemMessage::DeathWatchNotification {
      actor: watchee.clone(),
      existence_confirmed: true,
      address_terminated: false,
    },
  );
  assert_eq!(executor.manual.pending_dwms(), 1);
  executor.run_until_idle();
  assert_eq!(executor.manual.pending_dwms(), 0, "trailing DWN drained after Terminate in the same batch must not leak");

  // Path 2: A DWN queued in an open mailbox is drained when queued_to_dead_letters
  // closes the mailbox.
  executor.send_system_message(
    &watcher_close,
    SystemMessage::DeathWatchNotification {
      actor: watchee.clone(),
      existence_confirmed: true,
      address_terminated: false,
    },
  );
  assert_eq!(executor.manual.pending_dwms(), 1);
  executor.queued_to_dead_letters_by_ref(&watcher_close);
  assert_eq!(
    executor.manual.pending_dwms(),
    0,
    "DWN drained by mailbox.close() in queued_to_dead_letters must not leak"
  );

  // Path 3: Sending a DWN to an already-closed mailbox never incremented
  // pending_dwms and must not decrement another watcher's pending DWN.
  executor.send_system_message(
    &live_watcher,
    SystemMessage::DeathWatchNotification {
      actor: watchee.clone(),
      existence_confirmed: true,
      address_terminated: false,
    },
  );
  assert_eq!(executor.manual.pending_dwms(), 1);
  executor.send_system_message(
    &watcher_batch,
    SystemMessage::DeathWatchNotification { actor: watchee, existence_confirmed: true, address_terminated: false },
  );
  assert_eq!(
    executor.manual.pending_dwms(),
    1,
    "DWN rejected by an already-closed mailbox must not decrement pending_dwms"
  );
  executor.run_until_idle();
  assert_eq!(executor.manual.pending_dwms(), 0);
}

#[test]
fn external_child_releases_its_pending_death_watch_notification_on_start_or_abort() {
  for stop_parent in [false, true] {
    let executor = death_watch_executor();
    let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
    let watchee = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
    let other_watcher = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
    executor.stop(&watchee);
    executor.run_until_idle();

    if stop_parent {
      executor.stop(&parent);
    }
    let child = executor
      .try_spawn_child_from_weak(
        &parent,
        Props::new(|| Guardian),
        Some("child"),
        SupervisorStrategy::default_strategy(),
      )
      .unwrap();
    executor.send_system_message(
      &child,
      SystemMessage::DeathWatchNotification {
        actor: watchee.clone(),
        existence_confirmed: false,
        address_terminated: false,
      },
    );
    assert_eq!(executor.manual.pending_dwms(), 1);

    // Keep a second notice pending without scheduling its mailbox. It makes
    // an extra decrement visible even though the counter saturates at zero.
    let other_mailbox = executor.mailbox_of(&other_watcher).unwrap();
    other_mailbox
      .system_enqueue(SystemMessage::DeathWatchNotification {
        actor: watchee,
        existence_confirmed: true,
        address_terminated: false,
      })
      .unwrap();
    assert_eq!(executor.manual.pending_dwms(), 2);
    executor.run_until_idle();

    assert_eq!(executor.has_entry(&child), !stop_parent);
    assert_eq!(executor.manual.pending_dwms(), 1);
    executor.stop(&other_watcher);
    executor.run_until_idle();
    assert_eq!(executor.manual.pending_dwms(), 0);
  }
}

#[test]
fn external_child_starts_under_a_suspended_parent_and_inherits_both_suspends() {
  struct Child(Arc<Mutex<Vec<&'static str>>>);

  impl Actor for Child {
    fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.0.lock().unwrap().push("started");
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.0.lock().unwrap().push("received");
      Ok(())
    }
  }

  let executor = death_watch_executor();
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
  let marker = executor.try_spawn_user(Props::empty(), Some("marker")).unwrap();
  executor.run_until_idle();
  executor.send_system(&parent, SystemMessage::Suspend);
  executor.send_system(&parent, SystemMessage::Suspend);
  executor.run_until_idle();

  let events = Arc::new(Mutex::new(Vec::new()));
  let child_events = Arc::clone(&events);
  let child = executor
    .try_spawn_child_from_weak(
      &parent,
      Props::new(move || Child(Arc::clone(&child_events))),
      None,
      SupervisorStrategy::default_strategy(),
    )
    .unwrap();
  child.tell("buffered", executor.dead_letters());
  marker.tell("step", executor.dead_letters());
  assert!(executor.run_one());
  assert_eq!(*events.lock().unwrap(), Vec::<&str>::new());

  executor.run_until_idle();
  assert_eq!(*events.lock().unwrap(), ["started"]);
  executor.send_system(&parent, SystemMessage::Resume { cause: None });
  executor.run_until_idle();
  assert_eq!(*events.lock().unwrap(), ["started"]);
  executor.send_system(&parent, SystemMessage::Resume { cause: None });
  executor.run_until_idle();
  assert_eq!(*events.lock().unwrap(), ["started", "received"]);
}

// Pekko's `FunctionRef` reports a `Watch` or an `Unwatch` that names it on both
// sides as a bug and changes nothing (ActorRef.scala:985-987, 1019-1021).
#[test]
fn a_function_reference_ignores_a_watch_of_itself() {
  let executor = death_watch_executor();
  let reference = executor.function_ref("self", |_, _| panic!("a reference does not hear of itself"));
  for message in [
    SystemMessage::Watch { watchee: reference.clone(), watcher: reference.clone() },
    SystemMessage::Unwatch { watchee: reference.clone(), watcher: reference.clone() },
  ] {
    executor.send_system_message(&reference, message);
    assert!(!executor.is_watching(&reference, &reference));
  }
}

struct TerminationRecorder(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for TerminationRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.0.lock().unwrap().push(notice.target().clone());
    };
    Ok(())
  }
}

#[test]
fn unwatch_cancels_the_queued_notice_without_cancelling_a_new_watch() {
  let executor = death_watch_executor();
  let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let received = Arc::new(Mutex::new(Vec::new()));
  let inbox = received.clone();
  let watcher = executor.try_spawn_user(Props::new(move || TerminationRecorder(inbox.clone())), None).unwrap();
  executor.stop(&target);
  // Force notices through the boundary queue as well as the local executor.
  watcher.tell("queued first", watcher.clone());
  executor.watch(&watcher, &target);
  executor.unwatch(&watcher, &target);
  executor.watch(&watcher, &target);
  executor.run_until_idle();

  assert_eq!(*received.lock().unwrap(), alloc::vec![target]);
}

struct UnwatchBeforeDelivery {
  target: ActorRef,
  observed: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for UnwatchBeforeDelivery {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "stop target" {
      context.watch(&self.target);
      context.tell(&context.self_ref(), "unwatch target");
      context.stop(&self.target);
    } else if message == "unwatch target" {
      context.unwatch(&self.target);
      self.observed.lock().unwrap().push("unwatched");
    } else if message.is::<Terminated>() {
      self.observed.lock().unwrap().push("terminated");
    };
    Ok(())
  }
}

#[test]
fn an_actor_can_unwatch_after_the_target_stops_and_before_its_notice_is_delivered() {
  let executor = death_watch_executor();
  let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let observed = Arc::new(Mutex::new(Vec::new()));
  let trace = observed.clone();
  let target_ref = target.clone();
  let watcher = executor
    .try_spawn_user(
      Props::new(move || UnwatchBeforeDelivery { target: target_ref.clone(), observed: trace.clone() }),
      None,
    )
    .unwrap();

  watcher.tell("stop target", watcher.clone());
  executor.run_until_idle();

  assert!(executor.is_actor_terminated(&target));
  assert_eq!(*observed.lock().unwrap(), alloc::vec!["unwatched"]);
}

struct RecoveringParent {
  observations: Arc<Mutex<RecoveryObservations>>,
  failures: usize,
  stop_on_success: bool,
  spawn_worker: bool,
  strategy: SupervisorStrategy,
}

impl Actor for RecoveringParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let observations = Arc::clone(&self.observations);
    let failures = self.failures;
    let stop_on_success = self.stop_on_success;
    let spawn_worker = self.spawn_worker;
    let child = context
      .actor_of(
        Props::new(move || RecoveringChild {
          observations: Arc::clone(&observations),
          failures,
          stop_on_success,
          spawn_worker,
        }),
        "bob",
      )
      .expect("the child name is free");
    self.observations.lock().unwrap().child = Some(child);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let scope = RecoveryScope::enter(&self.observations);
    // The discarded behavior stack outlives child recovery, unlike this hook.
    context.change_behavior(move |_, _| {
      let _scope = &scope;
      Ok(())
    });
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let mut observations = self.observations.lock().unwrap();
    let depth = observations.active_recoveries;
    observations.restarts += 1;
    observations.restart_depths.push(depth);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct RecoveringChild {
  observations: Arc<Mutex<RecoveryObservations>>,
  failures: usize,
  stop_on_success: bool,
  spawn_worker: bool,
}

impl Actor for RecoveringChild {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let attempt = {
      let mut observations = self.observations.lock().unwrap();
      observations.attempts += 1;
      observations.attempts
    };
    if self.spawn_worker {
      let previous = self.observations.lock().unwrap().workers.last().cloned();
      if let Some(previous) = previous {
        let stopped = context.is_terminated(&previous);
        self.observations.lock().unwrap().previous_worker_stopped.push(stopped);
      }
      let worker = context.actor_of(Props::new(|| Guardian), "worker");
      {
        let mut observations = self.observations.lock().unwrap();
        observations.worker_creations.push(worker.is_ok());
        if let Ok(reference) = &worker {
          observations.workers.push(reference.clone());
        }
      }
      worker.expect("a failed attempt must release its worker name before recovery");
    }
    assert!(attempt > self.failures, "child initialization failed");
    if self.stop_on_success {
      context.stop(&context.self_ref());
    };
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.observations.lock().unwrap().received.push(text);
      if self.spawn_worker {
        let rejected = context.actor_of(Props::new(|| Guardian), "worker").is_err();
        self.observations.lock().unwrap().duplicate_worker_rejected = Some(rejected);
      }
    };
    Ok(())
  }
}

fn run_recovery(
  failures: usize,
  max_retries: u32,
  later_decision: Option<Directive>,
  stop_on_success: bool,
  spawn_worker: bool,
) -> (usize, usize, usize, bool, bool, usize) {
  let observations = Arc::new(Mutex::new(RecoveryObservations::default()));
  let decisions = Arc::new(Mutex::new(0));
  let notices = Arc::clone(&observations);
  let strategy = SupervisorStrategy::one_for_one(3)
    .with_decider(move |_, _| {
      let decision = {
        let mut count = decisions.lock().unwrap();
        *count += 1;
        *count
      };
      if decision > 1 {
        if let Some(directive) = later_decision {
          return directive;
        }
      }
      panic!("decider failed");
    })
    .with_child_terminated(move |_, child, _| notices.lock().unwrap().terminated.push(child.clone()));
  let mut system =
    ActorSystem::with_failure_catcher("RecoverySpec", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
  system.set_event_sink(Arc::new(RecoveryEventSink(Arc::clone(&observations))));
  let guardian = system.actor_of(Props::new(|| Guardian));
  let parent = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let observations = Arc::clone(&observations);
      move || RecoveringParent {
        observations: Arc::clone(&observations),
        failures,
        stop_on_success,
        spawn_worker,
        strategy: strategy.clone(),
      }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(max_retries),
  );
  let healthy_creations = Arc::new(Mutex::new(0));
  let values = Arc::new(Mutex::new(Vec::new()));
  let healthy = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let creations = Arc::clone(&healthy_creations);
      let values = Arc::clone(&values);
      move || {
        *creations.lock().unwrap() += 1;
        HealthyChild { value: 0, values: Arc::clone(&values) }
      }
    }),
    Some("healthy"),
    SupervisorStrategy::default_strategy(),
  );
  healthy.tell("increment", guardian.clone());
  healthy.tell("read", guardian.clone());
  system.run_until_idle();
  assert_eq!(*values.lock().unwrap(), alloc::vec![(healthy.clone(), 1)]);

  parent.tell("go", guardian.clone());
  system.run_until_idle();
  let child = observations.lock().unwrap().child.clone().expect("creation returned the child handle");
  if spawn_worker {
    let observed = observations.lock().unwrap();
    let stopped: Vec<bool> = observed.workers.iter().map(|worker| system.is_actor_terminated(worker)).collect();
    eprintln!(
      "worker creations: {:?}; previous worker stopped before retry: {:?}; worker stopped at end: {stopped:?}",
      observed.worker_creations, observed.previous_worker_stopped
    );
    assert_eq!(observed.worker_creations, alloc::vec![true, true]);
    assert_eq!(observed.previous_worker_stopped, alloc::vec![true]);
    assert_eq!(stopped, alloc::vec![true, false]);
    assert_ne!(observed.workers[0], observed.workers[1]);
  }
  let parent_stopped = system.is_actor_terminated(&parent);
  let child_stopped = system.is_actor_terminated(&child);
  assert_eq!(system.is_actor_terminated(&healthy), parent_stopped);
  if !parent_stopped {
    healthy.tell("read", guardian.clone());
    system.run_until_idle();
    let parent_restarts = observations.lock().unwrap().restarts;
    // D4b-1 (A): the parent keeps `healthy` across its restart, and the
    // `Recreate` the parent's later half sends recreates it, so the child is
    // created once up front and once more per parent restart.
    assert_eq!(*healthy_creations.lock().unwrap(), 1 + parent_restarts);
    // The recreated instance starts empty again, so the read after the
    // restart sees a fresh value.
    assert_eq!(*values.lock().unwrap(), alloc::vec![(healthy.clone(), 1), (healthy, 0)]);
  }
  if !child_stopped {
    child.tell("recovered", guardian);
    system.run_until_idle();
    assert_eq!(observations.lock().unwrap().received, alloc::vec!["recovered"]);
    if spawn_worker {
      assert_eq!(observations.lock().unwrap().duplicate_worker_rejected, Some(true));
    }
  }
  let observed = observations.lock().unwrap();
  assert_eq!(observed.active_recoveries, 0, "all parent recovery scopes must be released");
  assert_eq!(observed.restart_depths.len(), observed.restarts);
  assert!(observed.restart_depths.iter().all(|depth| *depth > 0), "parent recovery must be observed");
  let depth = *observed.restart_depths.iter().max().expect("parent restart was observed");
  eprintln!(
    "overlapping parent recoveries: {:?}; active at end: {}",
    observed.restart_depths, observed.active_recoveries
  );
  let child_notices = observed.terminated.iter().filter(|notice| *notice == &child).count();
  assert!(observed.terminated.iter().all(|notice| notice == &child || parent_stopped));
  let initialization_failures = observed.attempts.min(failures);
  let decider_failures = if later_decision.is_some() { 1 } else { initialization_failures };
  // A decider panic publishes no error for the failure it panicked on: the
  // child whose start failed is not logged, and the panic is logged once for
  // the parent instead. Only the failures the decider decided after that first
  // panic reach the event stream.
  let published_initialization_failures = initialization_failures - decider_failures;
  assert_eq!(
    observed
      .events
      .iter()
      .filter(|(cause, source)| cause == ACTOR_INITIALIZATION_CAUSE && source == &child.path().to_string())
      .count(),
    published_initialization_failures
  );
  assert_eq!(
    observed
      .events
      .iter()
      .filter(|(cause, source)| cause == core::any::type_name::<&str>() && source == &parent.path().to_string())
      .count(),
    decider_failures
  );
  // A `Recreate` or `Resume` that reaches the child without an instance
  // publishes `changing ... into Create` before each retried start.
  let create_conversions = observed.attempts.saturating_sub(1);
  assert_eq!(
    observed
      .events
      .iter()
      .filter(|(cause, source)| {
        cause == crate::kernel::actor::logging::Error::NO_CAUSE_NAME && source == &child.path().to_string()
      })
      .count(),
    create_conversions
  );
  assert_eq!(observed.events.len(), published_initialization_failures + decider_failures + create_conversions);
  eprintln!("failures={failures} limit={max_retries} attempts={} restarts={} depth={depth} parent_stopped={parent_stopped} child_stopped={child_stopped} notices={}", observed.attempts, observed.restarts, observed.terminated.len());
  (observed.attempts, observed.restarts, depth, parent_stopped, child_stopped, child_notices)
}

#[test]
fn repeated_child_recovery_failures_do_not_nest_parent_recovery() {
  assert_eq!(run_recovery(1, 3, None, false, false), (2, 1, 1, false, false, 0));
  assert_eq!(run_recovery(3, 3, None, false, false), (4, 3, 1, false, false, 0));
}

#[test]
fn a_retained_child_handles_messages_with_a_fresh_behavior_after_kill_recovery() {
  let mut system = ActorSystem::new("RecoverySpec", Arc::new(ChannelBoundary::new()));
  let guardian = system.actor_of(Props::new(|| Guardian));
  let observations = Arc::new(Mutex::new(RecoveryObservations::default()));
  let parent = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let observations = Arc::clone(&observations);
      move || RecoveringParent {
        observations: Arc::clone(&observations),
        failures: 0,
        stop_on_success: false,
        spawn_worker: false,
        strategy: SupervisorStrategy::default_strategy(),
      }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  let values = Arc::new(Mutex::new(Vec::new()));
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let values = Arc::clone(&values);
      move || HealthyChild { value: 0, values: Arc::clone(&values) }
    }),
    Some("child"),
    SupervisorStrategy::default_strategy(),
  );
  child.tell("increment", guardian.clone());
  child.tell("read", guardian.clone());
  system.run_until_idle();

  parent.tell(Kill, guardian.clone());
  system.run_until_idle();
  child.tell("read", guardian);
  system.run_until_idle();

  assert_eq!(observations.lock().unwrap().restarts, 1);
  assert_eq!(*values.lock().unwrap(), alloc::vec![(child.clone(), 1), (child, 0)]);
}

#[test]
fn repeated_child_recovery_failures_obey_parent_retry_limit() {
  assert_eq!(run_recovery(3, 2, None, false, false), (3, 2, 1, true, true, 1));
}

#[test]
fn child_recovery_preserves_restart_and_stop_decisions() {
  assert_eq!(run_recovery(3, 3, Some(Directive::Restart), false, false), (4, 1, 1, false, false, 0));
  assert_eq!(run_recovery(3, 3, Some(Directive::Stop), false, false), (2, 1, 1, false, true, 1));
}

#[test]
fn child_recovery_drains_stop_requests_and_termination_notices() {
  assert_eq!(run_recovery(1, 3, None, false, false), (2, 1, 1, false, false, 0));
  assert_eq!(run_recovery(1, 3, None, true, false), (2, 1, 1, false, true, 1));
}

#[test]
fn child_recovery_stops_workers_from_the_failed_initialization_attempt() {
  assert_eq!(run_recovery(1, 3, None, false, false), (2, 1, 1, false, false, 0));
  assert_eq!(run_recovery(1, 3, None, false, true), (2, 1, 1, false, false, 0));
}

impl Executor {
  /// Returns how many parent entries the registry holds.
  ///
  /// A stopped actor must not leave its entry behind, so the tests read the
  /// count after a spawn-and-stop cycle. This accessor exists only for tests
  /// and is not part of the crate's API.
  pub(crate) fn parent_entry_count(&self) -> usize {
    let mut count = usize::from(self.root_children.has_strategy()) + usize::from(self.system_children.has_strategy());
    if self.user_guardian().mailbox_endpoint().is_none() {
      count += usize::from(self.user_children.has_strategy());
    }
    for guardian in [&self.root_guardian, self.user_guardian(), &self.system_guardian] {
      for actor in self.collect_branch_actors(guardian) {
        if actor.children_hub().is_some_and(|hub| hub.has_strategy()) {
          count += 1;
        }
      }
    }
    count
  }

  pub(crate) fn suspend_count_of(&self, target: &ActorRef) -> Option<usize> {
    self.mailbox_of(target).map(|mailbox| mailbox.suspend_count())
  }

  pub(crate) fn shared_arc(&self) -> Arc<SharedTables> {
    Arc::clone(&self.shared)
  }

  pub(crate) fn new_with_scheduler(
    root: ActorPath,
    boundary: Arc<dyn ShardBoundary>,
    scheduler_settings: SchedulerSettings,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
    fatal_error_settings: FatalErrorSettings,
    _user_guardian_provided: bool,
  ) -> Self {
    let setup = setup::ActorSystemSetup::empty().with_setup(scheduler_settings);
    let parts = SystemParts::new(root.root().address().system(), &boundary, &setup, failure_catcher.clone());
    Self::new_for_system(root, boundary, parts, failure_catcher, fatal_error_settings, &setup, None, Weak::new(), None)
  }

  pub(crate) fn new(root: ActorPath, boundary: Arc<dyn ShardBoundary>) -> Self {
    Self::new_with_scheduler(root, boundary, SchedulerSettings::defaults(), None, FatalErrorSettings::defaults(), false)
  }

  /// Runs `act` with the own `ActorContext` of `actor` on its cell's lent
  /// state, as a lifecycle hook does. The user guardian's watches do not read
  /// the cell's state.
  pub(crate) fn in_context_of(&self, actor: &ActorRef, act: impl FnOnce(&mut ActorContext<'_>)) {
    let mailbox = self.mailbox_of(actor);
    let lent =
      mailbox.as_ref().and_then(|mailbox| mailbox.with_cell_mut(|cell| (cell.take_stack(), cell.take_local_state())));
    let (mut stack, mut local) = lent.unwrap_or_else(|| {
      assert!(self.is_user_guardian(actor), "the context of an actor needs its cell");
      (BehaviorStack::new(), CellLocalState::unlimited())
    });
    act(&mut ActorContext::new(actor, self.dead_letters(), self, &mut stack, &mut local));
    if let Some(mailbox) = mailbox {
      mailbox.with_cell_mut(|cell| {
        cell.restore_stack(stack);
        cell.restore_local_state(local);
      });
    }
  }

  /// Registers `watcher` for `target` with `message` as the notice, in the
  /// watcher's own context.
  pub(crate) fn watch_with<M: Any + Send + Sync + PartialEq>(&self, watcher: &ActorRef, target: &ActorRef, message: M) {
    self.in_context_of(watcher, |context| {
      context.watch_with(target, message);
    });
  }
}

impl ActorContext<'_> {
  /// Asks every child to stop, without unwatching any of them, as
  /// `ActorContext.stop` on each child does.
  pub(crate) fn stop_children(&mut self) {
    for child in self.children() {
      self.stop(&child);
    }
  }
}

#[cfg(test)]
mod uid_clash_restart {
  //! Supporting checks for the invariants the UidClash restart path relies on.
  //!
  //! Each test drives a real supervised restart through the executor and reads
  //! the ordering it produces. They complement the ported case in
  //! `crates/actor/bundle/tests/uid_clash_test.rs`: the ported case owns the
  //! "no bogus Terminated" contract, and these read the individual steps it
  //! rests on so a partial implementation shows up as a focused failure.
  use crate::kernel::actor::supervision;
  use crate::kernel::actor::supervision::ActorError;
  use crate::kernel::actor::supervision::FailureCause;

  use std::sync::Mutex;

  use alloc::{sync::Arc, vec::Vec};

  use crate::kernel::actor::actor_ref::ActorRef;
  use crate::kernel::actor::actor_system::ActorSystem;
  use crate::kernel::actor::supervision::SupervisorStrategy;
  use crate::kernel::actor::Actor;
  use crate::kernel::actor::ActorContext;
  use crate::kernel::actor::Props;
  use crate::kernel::actor::Terminated;
  use crate::kernel::executor::ShardBoundary;
  use crate::kernel::message::Message;
  use crate::kernel::tests::ChannelBoundary;
  use crate::kernel::tests::UnwindCatcher;

  /// A system whose actors run under the real panic catcher and a boundary that
  /// keeps messages queued until `run_until_idle` drains them. The helper wires
  /// `ChannelBoundary` (for the queue, so the `post_restart` self send is
  /// delivered rather than dropped) and `UnwindCatcher` (to turn a hook panic
  /// into a supervision event) explicitly.
  fn system(name: &str) -> ActorSystem {
    let boundary: Arc<dyn ShardBoundary> = Arc::new(ChannelBoundary::new());
    ActorSystem::with_failure_catcher(name, boundary, Arc::new(UnwindCatcher))
  }

  #[derive(Default)]
  struct RestartObservations {
    steps: Vec<&'static str>,
    // Whether the watched grandchild had finished stopping when `post_restart`
    // started a replacement.
    grandchild_stopped_before_post_restart: Option<bool>,
    // What this actor saw for the grandchild it watched and then stopped in
    // `pre_restart`.
    grandchild_terminated_notice: Option<bool>,
    old_grandchild: Option<ActorRef>,
    sibling_alive_in_post_restart: Option<bool>,
  }

  // A leaf actor that does nothing; the restart cases only need it to exist and
  // to be stoppable.
  struct Leaf;

  impl Actor for Leaf {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  // The actor whose restart the case drives. It is supervised for a restart,
  // keeps one watched grandchild, and reads the grandchild's stop state around
  // its own `post_restart`.
  struct RestartedParent {
    observations: Arc<Mutex<RestartObservations>>,
    grandchild: Option<ActorRef>,
    sibling: Option<ActorRef>,
  }

  impl Actor for RestartedParent {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      assert!(message.downcast_ref::<&'static str>() != Some(&"fail"), "restart on demand");
      if message.downcast_ref::<Terminated>().is_some() {
        self.observations.lock().expect("observations are not poisoned").grandchild_terminated_notice = Some(true);
      };
      Ok(())
    }

    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let grandchild = context.actor_of(Props::new(|| Leaf), "grandchild").expect("the grandchild name is free");
      self.grandchild = Some(context.watch(&grandchild));
      self.observations.lock().expect("observations are not poisoned").steps.push("grandchild started");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      if let Some(sibling) = &self.sibling {
        context.stop(sibling);
      }
      if let Some(grandchild) = self.grandchild.clone() {
        let mut observations = self.observations.lock().expect("observations are not poisoned");
        observations.steps.push("pre_restart");
        observations.old_grandchild = Some(grandchild.clone());
        drop(observations);
        context.stop(&grandchild);
      };
      Ok(())
    }

    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      // Read the old grandchild from shared state, not `self`: the replacement
      // is a fresh instance whose own `grandchild` is still `None` at this
      // point, so only the shared handle reaches the instance that stopped it.
      let old_grandchild = self.observations.lock().expect("observations are not poisoned").old_grandchild.clone();
      let stopped = old_grandchild.map(|old_grandchild| context.is_terminated(&old_grandchild));
      {
        let mut observations = self.observations.lock().expect("observations are not poisoned");
        observations.steps.push("post_restart");
        observations.grandchild_stopped_before_post_restart = stopped;
        observations.sibling_alive_in_post_restart =
          self.sibling.as_ref().map(|sibling| !context.is_terminated(sibling));
      };
      Ok(())
    }
  }

  fn spawn_restarted_parent(
    system: &mut ActorSystem,
    guardian: &ActorRef,
    observations: &Arc<Mutex<RestartObservations>>,
    sibling: Option<ActorRef>,
  ) -> ActorRef {
    let observations = Arc::clone(observations);
    system.downgrade().spawn_child(
      guardian,
      Props::new(move || RestartedParent {
        observations: Arc::clone(&observations),
        grandchild: None,
        sibling: sibling.clone(),
      }),
      Some("parent"),
      SupervisorStrategy::one_for_one(1),
    )
  }

  #[test]
  fn a_restart_completes_the_stop_of_the_grandchild_before_post_restart_replaces_it() {
    // The grandchild is stopped in `pre_restart`; `post_restart` must observe it
    // already stopped so the replacement never overlaps the old instance.
    let observations = Arc::new(Mutex::new(RestartObservations::default()));
    let mut system = system("RestartGuardSpec");
    let guardian = system.actor_of(Props::new(|| Leaf));
    let parent = spawn_restarted_parent(&mut system, &guardian, &observations, None);
    parent.tell("fail", parent.clone());
    system.run_until_idle();
    let observed = observations.lock().expect("observations are not poisoned");
    assert_eq!(observed.steps, alloc::vec!["grandchild started", "pre_restart", "post_restart"]);
    assert_eq!(
      observed.grandchild_stopped_before_post_restart,
      Some(true),
      "the stopped grandchild must report terminated inside post_restart"
    );
    drop(observed);
    system.terminate();
  }

  #[test]
  fn a_restart_keeps_the_watch_response_for_the_stopped_grandchild() {
    // The parent watched the grandchild. Stopping it must reach the parent as a
    // Terminated, which a no-op watch response would not replace.
    let observations = Arc::new(Mutex::new(RestartObservations::default()));
    let mut system = system("RestartWatchSpec");
    let guardian = system.actor_of(Props::new(|| Leaf));
    let parent = spawn_restarted_parent(&mut system, &guardian, &observations, None);
    parent.tell("fail", parent.clone());
    system.run_until_idle();
    let observed = observations.lock().expect("observations are not poisoned");
    assert_eq!(observed.grandchild_terminated_notice, Some(true), "the watcher must learn the grandchild stopped");
    drop(observed);
    system.terminate();
  }

  #[test]
  fn a_restart_of_one_child_keeps_the_other_child_stop_waiting() {
    let observations = Arc::new(Mutex::new(RestartObservations::default()));
    let mut system = system("RestartSiblingStopSpec");
    let guardian = system.actor_of(Props::new(|| Leaf));
    let sibling = system.downgrade().spawn_child(
      &guardian,
      Props::new(|| Leaf),
      Some("sibling"),
      SupervisorStrategy::one_for_one(1),
    );
    let received = Arc::new(Mutex::new(Vec::new()));
    let inbox = received.clone();
    let watcher = system.actor_of(Props::new(move || super::TerminationRecorder(inbox.clone())));
    system.watch(&watcher, &sibling);
    let restarted = spawn_restarted_parent(&mut system, &guardian, &observations, Some(sibling.clone()));

    // The failing child requests both stops in pre_restart. Its own child's
    // stop completes before post_restart; the restart waits for no other.
    restarted.tell("fail", guardian.clone());
    system.run_until_idle();

    let observed = observations.lock().unwrap();
    assert_eq!(observed.steps, alloc::vec!["grandchild started", "pre_restart", "post_restart"]);
    assert_eq!(observed.grandchild_stopped_before_post_restart, Some(true));
    // Whether the sibling is still alive in `post_restart` is not checked:
    // Pekko leaves it unordered. A stop of an actor that is not one's own
    // child marks nothing to wait for (Children.scala:132-133, `shallDie`
    // only for a child in `childrenRefs`), and the restart waits only for its
    // own dying children (FaultHandling.scala:114,
    // `setChildrenTerminationReason(Recreation(cause))`), while the sibling
    // handles its `Terminate` in its own run.
    assert!(system.is_actor_terminated(&sibling));
    assert_eq!(*received.lock().unwrap(), alloc::vec![sibling]);
  }
}

struct StashEverything;

impl Actor for StashEverything {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.stash();
    Ok(())
  }
}

type DeadLetterLog = Arc<Mutex<Vec<(ActorRef, &'static str)>>>;

/// Stands in for the system's dead letters with a handle that records what
/// reaches it, so the routing of a stash is observable.
///
/// A leftover reaches the dead letters handle wrapped in a `DeadLetter`
/// that names its original sender and recipient, as the mailbox clean-up
/// hands it over; the recorder reads the pair back out of the report.
fn record_dead_letters(executor: &Executor) -> (DeadLetterLog, EventStreamBus) {
  let bus = EventStreamBus::new();
  executor.set_dead_letter_bus(bus.downgrade());
  let delivered: DeadLetterLog = Arc::new(Mutex::new(Vec::new()));
  let inbox = delivered.clone();
  let recorded = executor.function_ref("recordedDeadLetters", move |_: Option<&ActorRef>, message: Message| {
    let dead = message.downcast_ref::<DeadLetter>().unwrap();
    inbox.lock().unwrap().push((dead.sender().clone(), *dead.message().downcast_ref::<&'static str>().unwrap()));
  });
  bus.subscribe(Some(recorded), event::EventClass::of::<DeadLetter>());
  (delivered, bus)
}

#[test]
fn a_stopped_actor_sends_its_stash_to_dead_letters_with_the_original_senders_in_order() {
  let executor = death_watch_executor();
  let (delivered, _bus) = record_dead_letters(&executor);
  let stasher = executor.try_spawn_user(Props::new(|| StashEverything), None).unwrap();
  let first_sender = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let second_sender = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  stasher.tell("a", first_sender.clone());
  stasher.tell("b", second_sender.clone());
  executor.run_until_idle();
  assert!(delivered.lock().unwrap().is_empty());

  executor.stop(&stasher);
  executor.run_until_idle();

  assert_eq!(*delivered.lock().unwrap(), alloc::vec![(first_sender, "a"), (second_sender, "b")]);
  let mailboxes: Vec<_> = [&executor.root_guardian, executor.user_guardian(), &executor.system_guardian]
    .into_iter()
    .flat_map(|guardian| executor.collect_branch_actors(guardian))
    .filter_map(|actor| actor.mailbox_endpoint().cloned())
    .collect();
  assert!(mailboxes.iter().all(|m| m.with_cell(|c| c.stash().is_empty()).unwrap_or(true)));
}

// Stashes every message and returns the stash to the mailbox in its stop hook,
// as `UnrestrictedStash.postStop` does.
struct UnstashOnStop;

impl Actor for UnstashOnStop {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.stash();
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.unstash_all();
    Ok(())
  }
}

struct TextRecorder(Arc<Mutex<Vec<&'static str>>>);

impl Actor for TextRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().push(*message.downcast_ref::<&'static str>().unwrap());
    Ok(())
  }
}

#[test]
fn a_stash_returned_by_the_stop_hook_reaches_dead_letters_and_other_actors_keep_their_queue() {
  let executor = death_watch_executor();
  let (delivered, _bus) = record_dead_letters(&executor);
  let stasher = executor.try_spawn_user(Props::new(|| UnstashOnStop), None).unwrap();
  let received = Arc::new(Mutex::new(Vec::new()));
  let other = executor
    .try_spawn_user(
      Props::new({
        let received = received.clone();
        move || TextRecorder(received.clone())
      }),
      None,
    )
    .unwrap();
  let sender = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  stasher.tell("a", sender.clone());
  stasher.tell("b", sender.clone());
  executor.run_until_idle();
  // A message for another actor waits in the shard's local queue during the stop.
  other.send_message(Message::new("x"), sender.clone());

  executor.stop(&stasher);
  // The stasher stops in its own run (Pekko's `Terminate`); the other
  // actor's message stays in its own mailbox and reaches it.
  executor.run_until_idle();

  assert_eq!(*delivered.lock().unwrap(), alloc::vec![(sender.clone(), "a"), (sender, "b")]);
  assert_eq!(*received.lock().unwrap(), alloc::vec!["x"]);
  assert_eq!(delivered.lock().unwrap().len(), 2);
}

// Stashes every message except `crash`, which fails it. The replacement fails
// in `post_restart`, so the restart that returned the stash ends in a stop.
struct FailingRestartStasher;

impl Actor for FailingRestartStasher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "crash", "crash (expected)");
    context.stash();
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    panic!("the replacement fails (expected)");
  }
}

#[test]
fn a_stash_returned_by_a_restart_whose_replacement_fails_reaches_dead_letters() {
  let executor = catching_executor("DeathWatch");
  let (delivered, _bus) = record_dead_letters(&executor);
  let stasher = executor.try_spawn_user(Props::new(|| FailingRestartStasher), None).unwrap();
  let sender = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  stasher.tell("a", sender.clone());
  stasher.tell("b", sender.clone());
  stasher.tell("crash", sender.clone());

  executor.run_until_idle();

  assert!(executor.is_actor_terminated(&stasher));
  assert_eq!(*delivered.lock().unwrap(), alloc::vec![(sender.clone(), "a"), (sender, "b")]);
}

#[test]
fn stashing_the_newest_stashed_delivery_again_is_refused_and_another_delivery_is_not() {
  let executor = death_watch_executor();
  let owner = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let sender = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.stash(owner.clone(), 1, Message::new("a"), sender.clone());

  let again = catch_unwind(std_panic::AssertUnwindSafe(|| {
    executor.stash(owner.clone(), 1, Message::new("a"), sender.clone());
  }));

  assert!(again.is_err());
  executor.stash(owner.clone(), 2, Message::new("b"), sender.clone());
  let mut death_watch = DeathWatch::new();
  executor.unstash_all(&owner, &mut death_watch);
  executor.stash(owner.clone(), 2, Message::new("b"), sender);
  assert_eq!(executor.mailbox_of(&owner).and_then(|mailbox| mailbox.with_cell(|c| c.stash().len())), Some(1));
}

// Unit tests for stage 3 of #234 (design, section 11.11.8): the release of
// condition 4, the wait on the wake signal, the
// work a run leaves, the stop of a running actor, and a panic that no
// catcher catches.
mod stage3 {
  use crate::kernel::actor::actor_system::configuration::LoggingSettings;
  use crate::kernel::actor::logging::LogLevel;
  use crate::kernel::actor::logging::LoggersSetup;
  use crate::kernel::actor::setup;
  use crate::kernel::actor::supervision;
  use crate::kernel::actor::supervision::ActorError;
  use crate::kernel::actor::supervision::FailureCause;
  use crate::kernel::dispatch::calling_thread::ManualExecutor;
  use crate::kernel::executor;
  use crate::kernel::message;
  use crate::kernel::tests::dilated;
  use alloc::vec;
  use fraktor_actor_port::WakeSignal;
  use std::eprintln;
  use std::format;
  #[cfg(feature = "test-support")]
  use std::panic as std_panic;
  use std::string::String;
  use std::sync::atomic::AtomicUsize;
  use std::sync::atomic::Ordering;
  use std::sync::Mutex;
  use std::thread;
  use std::time::Duration;
  use std::time::Instant;
  use std::vec::Vec;

  use crate::kernel::actor::actor_ref::ActorRef;
  use crate::kernel::actor::actor_system::ActorSystem;
  use crate::kernel::actor::dead_letter::DeadLetter;
  use crate::kernel::actor::Actor;
  use crate::kernel::actor::ActorContext;
  use crate::kernel::actor::Kill;
  use crate::kernel::actor::PoisonPill;
  use crate::kernel::actor::Props;
  use crate::kernel::event::EventClass;
  use crate::kernel::executor::Executor;
  use crate::kernel::message::Message;
  use crate::kernel::sync::Arc;
  use crate::kernel::tests::ChannelBoundary;
  use crate::kernel::tests::UnwindCatcher;

  fn system(name: &str) -> ActorSystem {
    ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
  }

  fn with_catcher(name: &str) -> ActorSystem {
    let setup = setup::ActorSystemSetup::empty()
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
      .with_setup(
        LoggersSetup::defaults().with_loggers(vec![crate::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
      );
    ActorSystem::with_setup_and_failure_catcher(name, Arc::new(ChannelBoundary::new()), setup, Arc::new(UnwindCatcher))
  }

  #[cfg(feature = "test-support")]
  fn without_catcher(name: &str) -> ActorSystem {
    ActorSystem::without_failure_catcher(name, Arc::new(ChannelBoundary::new()))
  }

  type Log = Arc<Mutex<Vec<String>>>;

  fn new_log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
  }

  fn entries(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
  }

  // Records every `&str` it receives.
  struct Recorder {
    log: Log,
    label: &'static str,
  }

  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        self.log.lock().unwrap().push(format!("{}:{text}", self.label));
      };
      Ok(())
    }
  }

  fn recorder(log: &Log, label: &'static str) -> Props {
    let log = Arc::clone(log);
    Props::new(move || Recorder { log: Arc::clone(&log), label })
  }

  // Collects the payloads of the dead letters the system publishes.
  fn dead_letters_of(system: &mut ActorSystem) -> Log {
    let collected = new_log();
    let sink = Arc::clone(&collected);
    let collector = system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        if let Some(text) = letter.message().downcast_ref::<&'static str>() {
          sink.lock().unwrap().push(String::from(*text));
        }
      }
    });
    system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
    collected
  }

  // ----- condition 1: the clones per message are counted by
  // kernel::tests::ownership and scripts/condition_one_coverage.py

  struct Sink;

  impl Actor for Sink {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  // ----- condition 4: the mailbox goes once the actor stops, or the system ends

  #[test]
  fn a_stopped_actor_releases_its_mailbox_once_its_handles_are_gone() {
    let mut system = system("ReleaseOnStop");
    let actor = system.actor_of(Props::new(|| Sink));
    let mailbox = actor.mailbox_weak();
    actor.tell(1_u32, actor.clone());
    actor.tell(2_u32, actor.clone());

    system.stop(&actor);
    drop(actor);
    system.run_until_idle();

    assert!(mailbox.upgrade().is_none(), "the stopped actor's mailbox is still held");
  }

  struct SetPeer(ActorRef);

  struct PeerHolder {
    peer: Option<ActorRef>,
  }

  impl Actor for PeerHolder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(SetPeer(peer)) = message.downcast_ref::<SetPeer>() {
        self.peer = Some(peer.clone());
      };
      Ok(())
    }
  }

  #[test]
  fn terminating_releases_mailboxes_that_hold_each_other_and_queued_messages() {
    let mut system = system("ReleaseOnTerminate");
    let a = system.actor_of(Props::new(|| PeerHolder { peer: None }));
    let b = system.actor_of(Props::new(|| PeerHolder { peer: None }));
    a.tell(SetPeer(b.clone()), b.clone());
    b.tell(SetPeer(a.clone()), a.clone());
    system.run_until_idle();
    a.tell(1_u32, b.clone());
    b.tell(2_u32, a.clone());
    let mailboxes = [a.mailbox_weak(), b.mailbox_weak()];

    system.terminate_and_run();
    drop(a);
    drop(b);

    assert!(mailboxes.iter().all(|mailbox| mailbox.upgrade().is_none()), "a mailbox is still held after terminate");
  }

  // ----- the wake signal

  #[test]
  fn a_send_from_another_thread_ends_the_wait_at_once() {
    let mut system = system("WaitForASend");
    let actor = system.actor_of(Props::new(|| Sink));
    let sender = system.dead_letters();
    let started = Instant::now();
    let sending = thread::spawn(move || {
      thread::sleep(dilated(Duration::from_millis(50)));
      actor.tell(1_u32, sender);
    });

    assert!(system.await_envelope(dilated(Duration::from_secs(5))));
    let waited = started.elapsed();
    sending.join().unwrap();
    eprintln!("await_envelope returned {waited:?} after a send 50ms in");
    assert!(waited < dilated(Duration::from_secs(2)), "the wait slept past the send: {waited:?}");
    assert!(system.run_one());
  }

  #[test]
  fn a_message_to_a_function_reference_from_another_thread_ends_the_wait() {
    let mut system = system("WaitForATestActor");
    let received = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&received);
    let probe = system.function_ref("probe", move |_: Option<&ActorRef>, _: Message| {
      counter.fetch_add(1, Ordering::SeqCst);
    });
    let sender = system.dead_letters();
    let started = Instant::now();
    let sending = thread::spawn(move || {
      thread::sleep(dilated(Duration::from_millis(50)));
      probe.tell(1_u32, sender);
    });

    assert!(system.await_envelope(dilated(Duration::from_secs(5))));
    let waited = started.elapsed();
    sending.join().unwrap();
    assert!(waited < dilated(Duration::from_secs(2)), "the wait slept past the message: {waited:?}");
    assert_eq!(received.load(Ordering::SeqCst), 1);
  }

  #[test]
  fn a_signal_for_work_already_done_waits_until_the_deadline() {
    let mut system = system("WaitPastAStaleSignal");
    let actor = system.actor_of(Props::new(|| Sink));
    actor.tell(1_u32, system.dead_letters());
    system.run_until_idle();

    let max = dilated(Duration::from_millis(100));
    let started = Instant::now();
    assert!(!system.await_envelope(max), "no work came");
    assert!(started.elapsed() >= max, "the wait ended before its deadline");
  }

  // ----- run_one

  // Fails on "boom", which leaves a run that handles only the Resume.
  struct FailsOnBoom {
    log: Log,
  }

  impl Actor for FailsOnBoom {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message == "boom" {
        self.log.lock().unwrap().push(String::from("boom"));
        panic!("boom");
      }
      if let Some(text) = message.downcast_ref::<&'static str>() {
        self.log.lock().unwrap().push(String::from(*text));
      };
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(String::from("restarted"));
      Ok(())
    }
  }

  fn fails_on_boom(log: &Log) -> Props {
    let log = Arc::clone(log);
    Props::new(move || FailsOnBoom { log: Arc::clone(&log) })
  }

  #[test]
  fn run_one_goes_past_a_run_that_handles_only_system_messages() {
    let mut system = with_catcher("RunOnePastSystemMessages");
    let log = new_log();
    let failing = system.actor_of(fails_on_boom(&log));
    let other = system.actor_of(recorder(&log, "other"));
    failing.tell("boom", failing.clone());
    assert!(system.run_one(), "the failing message");
    other.tell("x", other.clone());

    // The guardian's turn handles only the failure, so this call still
    // reaches the other actor's normal message.
    assert!(system.run_one(), "run_one stopped at a run of system messages only");
    assert_eq!(entries(&log), ["boom", "other:x"]);
    assert!(!system.run_one());
    assert_eq!(entries(&log), ["boom", "other:x", "restarted"]);
  }

  // ----- the work a run leaves (design of #234, section 11.11.2)

  #[test]
  fn a_failed_message_is_followed_by_the_restart_before_the_next_message() {
    let mut system = with_catcher("YieldOnFailure");
    let log = new_log();
    let actor = system.actor_of(fails_on_boom(&log));
    actor.tell("boom", actor.clone());
    actor.tell("next", actor.clone());

    system.run_until_idle();

    assert_eq!(entries(&log), ["boom", "restarted", "next"]);
  }

  #[test]
  fn a_kill_ends_the_run_and_the_messages_behind_it_go_to_dead_letters() {
    let mut system = with_catcher("YieldOnKill");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let actor = system.actor_of(recorder(&log, "a"));
    actor.tell("before", actor.clone());
    actor.tell(Kill, actor.clone());
    actor.tell("after", actor.clone());

    system.run_until_idle();

    assert_eq!(entries(&log), ["a:before"]);
    assert!(system.is_actor_terminated(&actor), "the default decider stops a killed actor");
    assert_eq!(entries(&dead), ["after"]);
  }

  #[test]
  fn a_poison_pill_ends_the_run_and_the_messages_behind_it_go_to_dead_letters() {
    let mut system = with_catcher("YieldOnPoisonPill");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let actor = system.actor_of(recorder(&log, "a"));
    actor.tell("before", actor.clone());
    actor.tell(PoisonPill, actor.clone());
    actor.tell("after", actor.clone());

    system.run_until_idle();

    assert_eq!(entries(&log), ["a:before"]);
    assert!(system.is_actor_terminated(&actor));
    assert_eq!(entries(&dead), ["after"]);
  }

  // Asks to stop after a reply, then fails the same message.
  struct StopsThenFails {
    log: Log,
    reply_to: ActorRef,
  }

  impl Actor for StopsThenFails {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message == "boom" {
        context.stop_and_reply_after_termination(self.reply_to.clone(), "bye");
        panic!("boom");
      };
      Ok(())
    }

    fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(format!("post_stop from {}", context.sender().path().name()));
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(String::from("restarted"));
      Ok(())
    }
  }

  #[test]
  fn a_stop_after_a_reply_wins_over_a_failure_of_the_same_message() {
    let mut system = with_catcher("YieldOnStopAndFailure");
    let log = new_log();
    let replies = new_log();
    let sink = Arc::clone(&replies);
    let reply_to = system.function_ref("reply-to", move |_: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        sink.lock().unwrap().push(String::from(*text));
      }
    });
    let failing_sender = system.function_ref("failing-sender", |_: Option<&ActorRef>, _: Message| {});
    let (actor_log, to) = (Arc::clone(&log), reply_to);
    let actor =
      system.actor_of(Props::new(move || StopsThenFails { log: Arc::clone(&actor_log), reply_to: to.clone() }));
    actor.tell("boom", failing_sender);

    system.run_until_idle();

    assert_eq!(entries(&log), ["post_stop from failing-sender"], "the actor restarted, or its hook missed the sender");
    assert!(system.is_actor_terminated(&actor));
    assert_eq!(entries(&replies), ["bye"]);
  }

  // Stops `target` on "stop", and records whether it has stopped on "check".
  struct StopsAnother {
    log: Log,
    target: ActorRef,
  }

  impl Actor for StopsAnother {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message == "stop" {
        context.stop(&self.target);
        self.log.lock().unwrap().push(String::from("x:stop"));
      } else if message == "check" {
        let stopped = context.is_terminated(&self.target);
        self.log.lock().unwrap().push(format!("x:check, stopped {stopped}"));
      };
      Ok(())
    }
  }

  #[test]
  fn a_stop_asked_for_in_receive_takes_effect_in_the_run_of_the_target() {
    let mut system = system("YieldOnBoundaryWork");
    let log = new_log();
    let target = system.actor_of(Props::new(|| Sink));
    let (actor_log, to) = (Arc::clone(&log), target.clone());
    let x = system.actor_of(Props::new(move || StopsAnother { log: Arc::clone(&actor_log), target: to.clone() }));
    let other = system.actor_of(recorder(&log, "other"));
    x.tell("stop", x.clone());
    for _ in 0..4 {
      x.tell("check", x.clone());
    }
    other.tell("b", other.clone());

    system.run_until_idle();

    // `context.stop` puts a `Terminate` on the target's system queue
    // (Pekko's `ActorCell.stop`): the run of x goes on up to the
    // throughput, and the target stops in its own run, after x's.
    assert_eq!(
      entries(&log),
      [
        "x:stop",
        "x:check, stopped false",
        "x:check, stopped false",
        "x:check, stopped false",
        "x:check, stopped false",
        "other:b"
      ]
    );
    assert!(system.is_actor_terminated(&target));
  }

  #[test]
  fn messages_that_leave_nothing_behind_go_on_up_to_the_throughput() {
    let mut system = system("ContinueUpToTheThroughput");
    let log = new_log();
    let x = system.actor_of(recorder(&log, "x"));
    let other = system.actor_of(recorder(&log, "other"));
    for text in ["1", "2", "3", "4", "5", "6"] {
      x.tell(text, x.clone());
    }
    other.tell("b", other.clone());

    system.run_until_idle();

    assert_eq!(entries(&log), ["x:1", "x:2", "x:3", "x:4", "x:5", "other:b", "x:6"]);
  }

  // ----- a stop asked for while the actor runs

  // Stops itself and `other` on its first message.
  struct StopsBoth {
    log: Log,
    other: ActorRef,
  }

  impl Actor for StopsBoth {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let me = context.self_ref();
      context.stop(&me);
      context.stop(&self.other);
      let still = (context.is_terminated(&me), context.is_terminated(&self.other));
      self.log.lock().unwrap().push(format!("terminated in receive: {still:?}"));
      Ok(())
    }
  }

  #[test]
  fn stops_asked_for_in_receive_happen_once_the_run_has_returned() {
    let mut system = system("StopsAfterTheRun");
    let log = new_log();
    let other = system.actor_of(Props::new(|| Sink));
    let (actor_log, to) = (Arc::clone(&log), other.clone());
    let actor = system.actor_of(Props::new(move || StopsBoth { log: Arc::clone(&actor_log), other: to.clone() }));
    actor.tell(1_u32, actor.clone());

    system.run_until_idle();

    assert_eq!(entries(&log), ["terminated in receive: (false, false)"]);
    assert!(system.is_actor_terminated(&actor));
    assert!(system.is_actor_terminated(&other));
  }

  // ----- a panic that no catcher catches (design of #234, section 11.11.2)

  // Panics in `receive`, and counts the instances dropped.
  #[cfg(feature = "test-support")]
  struct PanicsInReceive {
    drops: Arc<AtomicUsize>,
  }

  #[cfg(feature = "test-support")]
  impl Actor for PanicsInReceive {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      panic!("receive fails");
    }
  }

  #[cfg(feature = "test-support")]
  impl Drop for PanicsInReceive {
    fn drop(&mut self) {
      self.drops.fetch_add(1, Ordering::SeqCst);
    }
  }

  /// Runs without a catcher because the standard boundary now supplies one;
  /// this is the port's counterpart of Pekko's fatal path.
  #[cfg(feature = "test-support")]
  #[test]
  fn a_panic_without_a_catcher_reaches_the_caller_and_the_system_terminates() {
    let mut system = without_catcher("FatalReceive");
    let drops = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&drops);
    let failing = system.actor_of(Props::new(move || PanicsInReceive { drops: Arc::clone(&counted) }));
    let log = new_log();
    let other = system.actor_of(recorder(&log, "other"));
    let mailboxes = [failing.mailbox_weak(), other.mailbox_weak()];
    failing.tell(1_u32, failing.clone());
    other.tell("late", other.clone());

    let unwound = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| system.run_until_idle()));

    assert!(unwound.is_err(), "the panic did not reach the caller");
    assert!(system.is_terminated(), "the panic did not terminate the system");
    assert_eq!(drops.load(Ordering::SeqCst), 1, "terminating did not drop the actor");
    system.run_until_idle();
    assert!(entries(&log).is_empty(), "a message was delivered after the panic: {:?}", entries(&log));
    drop(failing);
    drop(other);
    assert!(mailboxes.iter().all(|mailbox| mailbox.upgrade().is_none()), "a mailbox outlived the terminated system");
  }

  /// Counts what happens to it as the system ends after its panic.
  #[cfg(feature = "test-support")]
  #[derive(Default)]
  struct EndCounts {
    post_stops: AtomicUsize,
    drops: AtomicUsize,
    drops_while_unwinding: AtomicUsize,
    callbacks: AtomicUsize,
  }

  #[cfg(feature = "test-support")]
  struct PanicsAndCounts {
    counts: Arc<EndCounts>,
  }

  #[cfg(feature = "test-support")]
  impl Actor for PanicsAndCounts {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      panic!("receive fails");
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.counts.post_stops.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  #[cfg(feature = "test-support")]
  impl Drop for PanicsAndCounts {
    fn drop(&mut self) {
      self.counts.drops.fetch_add(1, Ordering::SeqCst);
      if thread::panicking() {
        self.counts.drops_while_unwinding.fetch_add(1, Ordering::SeqCst);
      }
    }
  }

  /// With `jvm-exit-on-fatal-error` off, the uncaught handler calls
  /// `terminate()` (`ActorSystem.scala:894-896`): the system ends, with its
  /// `post_stop` and termination callbacks, before the panic reaches the
  /// caller, and no user type is dropped while the panic unwinds.
  #[cfg(feature = "test-support")]
  #[test]
  fn a_panic_without_a_catcher_terminates_the_system_before_it_reaches_the_caller() {
    let mut system = without_catcher("FatalReceiveTerminates");
    let counts = Arc::new(EndCounts::default());
    let actor_counts = Arc::clone(&counts);
    let failing = system.actor_of(Props::new(move || PanicsAndCounts { counts: Arc::clone(&actor_counts) }));
    let callback_counts = Arc::clone(&counts);
    system
      .register_on_termination(move || {
        callback_counts.callbacks.fetch_add(1, Ordering::SeqCst);
      })
      .expect("a running system accepts a termination callback");
    let future = system.when_terminated();
    failing.tell(1_u32, failing.clone());

    let unwound = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| system.run_until_idle()));

    let ended = (
      future.is_completed(),
      counts.post_stops.load(Ordering::SeqCst),
      counts.drops.load(Ordering::SeqCst),
      counts.callbacks.load(Ordering::SeqCst),
    );
    assert!(unwound.is_err(), "the panic did not reach the caller");
    assert_eq!(ended, (true, 1, 1, 1), "(terminated, post_stop, drop, callback) when the panic returned");
    assert_eq!(
      counts.drops_while_unwinding.load(Ordering::SeqCst),
      0,
      "a user type was dropped while the panic unwound"
    );
    system.run_until_idle();
    assert_eq!(counts.callbacks.load(Ordering::SeqCst), 1, "a termination callback ran twice");
  }

  #[cfg(feature = "test-support")]
  struct PanicsInPreStart;

  #[cfg(feature = "test-support")]
  impl Actor for PanicsInPreStart {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      panic!("pre_start fails");
    }
  }

  /// Runs without a catcher because the standard boundary now supplies one;
  /// this is the port's counterpart of Pekko's fatal path.
  #[cfg(feature = "test-support")]
  #[test]
  fn a_panic_in_pre_start_without_a_catcher_terminates_the_system() {
    let mut system = without_catcher("FatalPreStart");

    // The actor starts in its own run (Pekko's `Create`), so the panic comes
    // out of the call that runs it, not out of `actor_of`.
    system.actor_of(Props::new(|| PanicsInPreStart));
    assert!(!system.is_terminated());
    let unwound = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| system.run_until_idle()));

    assert!(unwound.is_err());
    assert!(system.is_terminated());
  }

  #[cfg(feature = "test-support")]
  struct PanicsInPostStop {
    drops: Arc<AtomicUsize>,
  }

  #[cfg(feature = "test-support")]
  impl Actor for PanicsInPostStop {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      panic!("post_stop fails");
    }
  }

  #[cfg(feature = "test-support")]
  impl Drop for PanicsInPostStop {
    fn drop(&mut self) {
      self.drops.fetch_add(1, Ordering::SeqCst);
    }
  }

  #[cfg(feature = "test-support")]
  struct DropCountedMessage {
    drops: Arc<AtomicUsize>,
  }

  #[cfg(feature = "test-support")]
  impl Drop for DropCountedMessage {
    fn drop(&mut self) {
      self.drops.fetch_add(1, Ordering::SeqCst);
    }
  }

  /// When `post_stop` panics on a catcherless boundary before
  /// `queued_to_dead_letters`, unwind cleanup must close the mailbox before
  /// removing the actor from `s.actors`, so `RunGuard::drop` drops the cell
  /// instead of returning it to an open orphaned mailbox.
  #[cfg(feature = "test-support")]
  #[test]
  fn a_panic_in_post_stop_without_a_catcher_closes_mailbox_and_releases_cell() {
    let mut system = without_catcher("FatalPostStop");
    let actor_drops = Arc::new(AtomicUsize::new(0));
    let counted_actor = Arc::clone(&actor_drops);
    let failing = system.actor_of(Props::new(move || PanicsInPostStop { drops: Arc::clone(&counted_actor) }));
    system.run_until_idle();

    let mailbox = failing.mailbox_weak();
    let queued_drops = Arc::new(AtomicUsize::new(0));
    failing.tell(DropCountedMessage { drops: Arc::clone(&queued_drops) }, failing.no_sender());
    Executor::lend(system.executor_for_test(), |executor| executor.stop(&failing));

    let unwound = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| system.run_until_idle()));

    assert!(unwound.is_err(), "the post_stop panic did not reach the caller");
    assert!(system.is_terminated(), "the post_stop panic did not terminate the system");
    assert!(
      failing.mailbox_endpoint().is_some_and(|endpoint| endpoint.is_closed()),
      "the mailbox stayed open after unwinding out of post_stop"
    );
    assert_eq!(actor_drops.load(Ordering::SeqCst), 1, "unwinding out of post_stop leaked the actor cell");
    assert_eq!(queued_drops.load(Ordering::SeqCst), 1, "unwinding out of post_stop leaked queued messages");
    drop(failing);
    assert!(mailbox.upgrade().is_none(), "a mailbox outlived the terminated system");
  }

  // ----- a stop is handled by the run that waits for the mailbox

  #[test]
  fn a_stop_is_handled_by_the_run_that_waits_for_the_mailbox() {
    let mut system = system("StopTakesTheRun");
    let dead = dead_letters_of(&mut system);
    let actor = system.actor_of(Props::new(|| Sink));
    system.run_until_idle();
    actor.tell("queued", actor.clone());
    let waiting = Executor::lend(system.executor_for_test(), |executor| !executor.manual.is_empty());
    assert!(waiting, "the send left no run");

    // `ActorSystem::stop` on a top-level actor goes through `/user`'s
    // `StopChild` (`ActorSystem.scala:970-979`), so this rule is reached
    // through the executor's own stop, which is what the guardians and
    // `ActorContext::stop` use.
    Executor::lend(system.executor_for_test(), |executor| executor.stop(&actor));

    // The `Terminate` joins the run that waits (Pekko's `systemDispatch`
    // finds the mailbox scheduled): that run handles it before the message,
    // and the message goes to dead letters as the mailbox closes.
    let run = Executor::lend(system.executor_for_test(), |executor| ManualExecutor::pop_run(&executor.manual));
    let run = run.expect("the run of the actor no longer waits");
    let waiting = Executor::lend(system.executor_for_test(), |executor| !executor.manual.is_empty());
    assert!(!waiting, "the stop left a second run");
    Executor::lend(system.executor_for_test(), |executor| executor.run_mailbox(run, None));
    assert!(system.is_actor_terminated(&actor));
    assert_eq!(entries(&dead), ["queued"]);
  }

  // ----- review of PR #284

  // Pekko resolves a selection when it is sent: a path that names no actor
  // then gives a dead letter, and an actor created at that path afterwards
  // does not receive it.
  #[test]
  fn a_selection_sent_before_the_actor_exists_does_not_reach_it_later() {
    let mut system = system("SelectionBeforeCreation");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let path = system.dead_letters().path().parent().with_child("user").with_child("worker");
    let sender = system.dead_letters();

    system.actor_selection(&path).tell("init", sender.clone());
    let worker = system.actor_of_named(recorder(&log, "worker"), "worker").expect("the name is free");
    system.actor_selection(&path).tell("start", sender);
    system.run_until_idle();

    assert_eq!(entries(&log), ["worker:start"]);
    assert_eq!(entries(&dead), ["init"]);
    drop(worker);
  }

  // Starts a child, and stops itself once a child has stopped.
  struct StopsOnChildTerminated;

  impl Actor for StopsOnChildTerminated {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.actor_of(Props::new(|| Sink), "child").expect("the child starts");
      Ok(())
    }

    fn supervisor_strategy(&self) -> supervision::SupervisorStrategy {
      supervision::SupervisorStrategy::default_strategy().with_child_terminated(
        |context: &mut ActorContext<'_>, _child: &ActorRef, _siblings: &[ActorRef]| {
          let me = context.self_ref();
          context.stop(&me);
        },
      )
    }
  }

  // A PoisonPill stops at the boundary, as before stage 3: a stop that the
  // stop's own child-terminated hook asks for waits until the first stop has
  // finished, and the actor stops once.
  #[test]
  fn a_poison_pill_stops_an_actor_once_when_its_hook_asks_to_stop_it_again() {
    let mut system = system("PoisonPillOnce");
    let parent = system.actor_of(Props::new(|| StopsOnChildTerminated));
    let stopped = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&stopped);
    let watched = parent.clone();
    system.downgrade().on_termination(move |actor: &ActorRef| {
      if actor == &watched {
        seen.lock().unwrap().push(actor.clone());
      }
    });

    parent.tell(PoisonPill, parent.clone());
    system.run_until_idle();

    assert_eq!(stopped.lock().unwrap().len(), 1, "the parent stopped twice");
    assert!(system.is_actor_terminated(&parent));
  }

  // Watches `target` with a custom notice.
  struct WatchesWith {
    target: ActorRef,
  }

  impl Actor for WatchesWith {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.watch_with(&self.target, "gone");
      Ok(())
    }
  }

  #[test]
  fn terminating_releases_mailboxes_that_a_custom_watch_holds() {
    let mut system = system("ReleaseCustomWatch");
    let target = system.actor_of(Props::new(|| Sink));
    let to = target.clone();
    let watcher = system.actor_of(Props::new(move || WatchesWith { target: to.clone() }));
    let mailboxes = [target.mailbox_weak(), watcher.mailbox_weak()];

    system.terminate_and_run();
    drop(target);
    drop(watcher);

    assert!(mailboxes.iter().all(|mailbox| mailbox.upgrade().is_none()), "a custom watch kept a mailbox");
  }

  // A boundary that hands out no wake signal.
  struct WithoutSignal(ChannelBoundary);

  impl executor::ShardBoundary for WithoutSignal {
    fn monotonic_time(&self) -> Option<Duration> {
      self.0.monotonic_time()
    }

    fn post(&self, envelope: message::Envelope) {
      self.0.post(envelope);
    }

    fn poll(&self) -> Option<message::Envelope> {
      self.0.poll()
    }

    fn poll_within(&self, max: Duration) -> Option<message::Envelope> {
      self.0.poll_within(max)
    }

    fn has_pending(&self) -> bool {
      self.0.has_pending()
    }

    fn close(&self) {
      self.0.close();
    }
  }

  // A boundary that hands out a wake signal but no clock.
  struct WithoutClock(ChannelBoundary);

  impl executor::ShardBoundary for WithoutClock {
    fn post(&self, envelope: message::Envelope) {
      self.0.post(envelope);
    }

    fn poll(&self) -> Option<message::Envelope> {
      self.0.poll()
    }

    fn poll_within(&self, max: Duration) -> Option<message::Envelope> {
      self.0.poll_within(max)
    }

    fn has_pending(&self) -> bool {
      self.0.has_pending()
    }

    fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
      self.0.wake_signal()
    }

    fn close(&self) {
      self.0.close();
    }
  }

  #[test]
  fn without_a_signal_a_send_to_a_mailbox_from_another_thread_ends_the_wait() {
    let mut system = ActorSystem::new("WaitWithoutSignal", Arc::new(WithoutSignal(ChannelBoundary::new())));
    let actor = system.actor_of(Props::new(|| Sink));
    let sender = system.dead_letters();
    let started = Instant::now();
    let sending = thread::spawn(move || {
      thread::sleep(dilated(Duration::from_millis(50)));
      actor.tell(1_u32, sender);
    });

    assert!(system.await_envelope(dilated(Duration::from_secs(5))));
    let waited = started.elapsed();
    sending.join().unwrap();
    assert!(waited < dilated(Duration::from_secs(2)), "the wait slept past the send: {waited:?}");
  }

  #[test]
  fn without_a_clock_a_signal_for_work_already_done_does_not_end_the_wait() {
    let mut system = ActorSystem::new("WaitWithoutClock", Arc::new(WithoutClock(ChannelBoundary::new())));
    let actor = system.actor_of(Props::new(|| Sink));
    actor.tell(1_u32, system.dead_letters());
    system.run_until_idle();

    let max = dilated(Duration::from_millis(100));
    let started = Instant::now();
    assert!(!system.await_envelope(max), "no work came");
    assert!(started.elapsed() >= max, "the wait ended before its deadline");
  }

  #[test]
  fn a_named_child_of_the_user_guardian_is_refused_a_top_level_name_once_the_guardian_has_a_record() {
    let mut system = system("UserGuardianNames");
    let taken = system.actor_of_named(Props::new(|| Sink), "x").expect("the name is free");
    let guardian = system.resolve_actor_ref(&taken.path().parent());
    let weak = system.downgrade();
    weak
      .try_spawn_child(&guardian, Props::new(|| Sink), Some("y"), supervision::SupervisorStrategy::default_strategy())
      .expect("y is free");

    let again = weak.try_spawn_child(
      &guardian,
      Props::new(|| Sink),
      Some("x"),
      supervision::SupervisorStrategy::default_strategy(),
    );

    assert!(again.is_err(), "a second top-level actor named x started");
  }
}

// Stage 4a of #234 (design, section 11.12.12): the start and the stop of an
// actor are its own `Create` and `Terminate`, a parent learns of a child's
// end from its `ChildTerminated`, a restart waits for the children it
// stopped, and the decision for a child's failure waits while its parent is
// suspended.
mod stage4a {
  use super::{
    arm_observation, observed_run_one, observed_run_task, observed_run_until_idle, run_popped_task, take_observation,
  };
  use crate::kernel::actor::actor_system::configuration::LoggingSettings;
  use crate::kernel::actor::logging::LogLevel;
  use crate::kernel::actor::logging::LoggersSetup;
  use crate::kernel::actor::setup;
  use crate::kernel::actor::supervision;
  use crate::kernel::actor::supervision::ActorError;
  use crate::kernel::actor::supervision::FailureCause;
  use crate::kernel::dispatch::calling_thread::ManualExecutor;
  use alloc::boxed::Box;
  use alloc::vec;
  use core::mem;
  use core::time::Duration;
  use std::format;
  use std::panic as std_panic;
  use std::string::String;
  use std::string::ToString;
  use std::sync::atomic::AtomicUsize;
  use std::sync::atomic::Ordering;
  use std::sync::Mutex;
  use std::vec::Vec;

  use crate::kernel::actor::actor_path::ActorPath;
  use crate::kernel::actor::actor_ref::ActorRef;
  use crate::kernel::actor::actor_system::ActorSystem;
  use crate::kernel::actor::dead_letter::AllDeadLetters;
  use crate::kernel::actor::dead_letter::DeadLetter;
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
  use crate::kernel::actor::error::ActorCreationError;
  use crate::kernel::actor::error::InvalidActorNameException;
  use crate::kernel::actor::supervision::Directive;
  use crate::kernel::actor::supervision::RestartLimit;
  use crate::kernel::actor::supervision::RestartWindow;
  use crate::kernel::actor::supervision::SupervisorStrategy;
  use crate::kernel::actor::Actor;
  use crate::kernel::actor::ActorContext;
  use crate::kernel::actor::PoisonPill;
  use crate::kernel::actor::Props;
  use crate::kernel::actor::Terminated;
  use crate::kernel::dispatch::SystemMessage;
  use crate::kernel::event::EventClass;
  use crate::kernel::executor::Executor;
  use crate::kernel::message::Message;
  use crate::kernel::sync::Arc;
  use crate::kernel::sync::Weak;
  use crate::kernel::tests::ChannelBoundary;
  use crate::kernel::tests::UnwindCatcher;

  // Replays specs/actor_termination.qnt on an actor tree (#739).
  mod actor_termination_mbt_test;
  // Replays crates/actor/kernel/specs/impl/child_order_impl.qnt on `Siblings` (#333).
  mod child_order_mbt_test;
  // Replays specs/failure_cause.qnt on a grandparent, a parent and a child (#714).
  mod failure_cause_mbt_test;
  // Replays specs/post_restart_supervision.qnt on a parent and its child (#739).
  mod post_restart_supervision_mbt_test;
  // Replays crates/actor/kernel/specs/impl/restart_pending_child_impl.qnt on a parent and its held child (#1413).
  mod restart_pending_child_mbt_test;

  type Log = Arc<Mutex<Vec<String>>>;
  type Hook = Arc<dyn Fn(&mut ActorContext<'_>) + Send + Sync>;

  fn with_catcher(name: &str) -> ActorSystem {
    let setup = setup::ActorSystemSetup::empty()
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
      .with_setup(
        LoggersSetup::defaults().with_loggers(vec![crate::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
      );
    ActorSystem::with_setup_and_failure_catcher(name, Arc::new(ChannelBoundary::new()), setup, Arc::new(UnwindCatcher))
  }

  fn new_log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
  }

  fn entries(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
  }

  fn position(log: &[String], entry: &str) -> usize {
    log.iter().position(|held| held == entry).unwrap_or_else(|| panic!("{entry} is not in {log:?}"))
  }

  // Records its life and every `&str` it receives as `label:what`. It fails
  // `receive` on `fail_on`, and `pre_restart` runs `on_pre_restart` in place
  // of the default (stop the children, then `post_stop`).
  #[derive(Clone)]
  struct Node {
    label: &'static str,
    log: Log,
    fail_on: Option<&'static str>,
    on_pre_restart: Option<Hook>,
    post_restart_runs_pre_start: bool,
    strategy: Option<SupervisorStrategy>,
  }

  impl Node {
    fn new(label: &'static str, log: &Log) -> Self {
      Self {
        label,
        log: Arc::clone(log),
        fail_on: None,
        on_pre_restart: None,
        post_restart_runs_pre_start: false,
        strategy: None,
      }
    }

    fn failing_on(mut self, text: &'static str) -> Self {
      self.fail_on = Some(text);
      self
    }

    fn on_pre_restart(mut self, hook: impl Fn(&mut ActorContext<'_>) + Send + Sync + 'static) -> Self {
      self.on_pre_restart = Some(Arc::new(hook));
      self
    }

    /// Makes `post_restart` run `pre_start` after recording itself, as the
    /// default `Actor::post_restart` does, so a restart records the second
    /// `pre_start` too (design section 11.13.5).
    fn post_restart_runs_pre_start(mut self) -> Self {
      self.post_restart_runs_pre_start = true;
      self
    }

    /// Makes the node apply `strategy` to its own children, in place of
    /// the default strategy.
    fn supervising_with(mut self, strategy: SupervisorStrategy) -> Self {
      self.strategy = Some(strategy);
      self
    }

    fn props(&self) -> Props {
      let node = self.clone();
      Props::new(move || node.clone())
    }

    fn record(&self, what: &str) {
      self.log.lock().unwrap().push(format!("{}:{what}", self.label));
    }
  }

  impl Actor for Node {
    fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.record("pre_start");
      Ok(())
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      self.strategy.clone().unwrap_or_else(SupervisorStrategy::default_strategy)
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        assert!(Some(*text) != self.fail_on, "{} fails on {text}", self.label);
        self.record(text);
      };
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.record("post_stop");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.record("pre_restart");
      match self.on_pre_restart.clone() {
        | Some(hook) => hook(context),
        | None => {
          context.stop_children();
          self.post_stop_with_context(context)?;
        },
      };
      Ok(())
    }

    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.record("post_restart");
      if self.post_restart_runs_pre_start {
        self.pre_start(context)?;
      };
      Ok(())
    }
  }

  // Collects the `&str` payloads, and the `Terminated` notices (a dead
  // letter suppression, as in Pekko), that reach dead letters.
  fn dead_letters_of(system: &mut ActorSystem) -> Log {
    let collected = new_log();
    let sink = Arc::clone(&collected);
    let collector = system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
      let letter = match (message.downcast_ref::<DeadLetter>(), message.downcast_ref::<SuppressedDeadLetter>()) {
        | (Some(letter), _) => letter.message().clone(),
        | (None, Some(letter)) => letter.message().clone(),
        | (None, None) => return,
      };
      if let Some(text) = letter.downcast_ref::<&'static str>() {
        sink.lock().unwrap().push(String::from(*text));
      }
      if letter.downcast_ref::<Terminated>().is_some() {
        sink.lock().unwrap().push(String::from("Terminated"));
      }
    });
    let stream = system.event_stream();
    stream.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    stream.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
    collected
  }

  fn spawn(system: &ActorSystem, parent: &ActorRef, node: &Node, strategy: SupervisorStrategy) -> ActorRef {
    system.downgrade().spawn_child(parent, node.props(), Some(node.label), strategy)
  }

  struct Siblings {
    system: ActorSystem,
    log: Log,
    parent: ActorRef,
    a: ActorRef,
    b: ActorRef,
  }

  impl Siblings {
    fn new(order: [&'static str; 2], strategy: SupervisorStrategy) -> Self {
      let mut system = with_catcher("ChildOrder");
      let log = new_log();
      let parent = system.actor_of(Node::new("parent", &log).supervising_with(strategy).props());
      let children = order.map(|name| {
        spawn(&system, &parent, &Node::new(name, &log).failing_on("boom"), SupervisorStrategy::default_strategy())
      });
      let [a, b] = if order[0] == "a" { children } else { [children[1].clone(), children[0].clone()] };
      system.run_until_idle();
      Self { system, log, parent, a, b }
    }

    /// How many hooks the children and the parent have run so far.
    fn hooks_so_far(&self) -> usize {
      self.log.lock().unwrap().len()
    }

    /// The children whose `hook` ran after the first `since` hooks, in the
    /// order it ran. A child runs in the order its first message reserved
    /// its mailbox, so this is the order of the first sends across the two.
    fn hook_order(&self, hook: &str, since: usize) -> Vec<&'static str> {
      self.log.lock().unwrap()[since..]
        .iter()
        .filter_map(|entry| ["a", "b"].into_iter().find(|name| *entry == format!("{name}:{hook}")))
        .collect()
    }

    fn counts(&self) -> [u32; 2] {
      let hub = self.parent.children_hub().expect("the parent has child records");
      [&self.a, &self.b].map(|child| hub.child_restart_count_for_test(child).expect("the child is registered"))
    }

    fn decide_after_failure(&mut self, failed: &ActorRef) -> Vec<(&'static str, &'static str)> {
      failed.tell("boom", failed.clone());
      assert!(self.system.run_one(), "the child ran the failing message");
      // A normal message delimits the parent's turn after its Failed.
      // Start the trace after the child's turn, then take it before the
      // siblings run their own system messages.
      arm_observation(self.system.executor_for_test());
      self.parent.tell("tick", self.parent.clone());
      assert!(observed_run_one(&mut self.system), "the parent handled the marker after Failed");
      self.take_child_sends()
    }

    /// What each of `a` and `b` received. The order across the two children
    /// is the decision's (`AllForOneChildren`), checked by its own tests: the
    /// queues show the order of each child's messages only.
    fn per_child(sends: &[(&'static str, &'static str)]) -> [Vec<&'static str>; 2] {
      ["a", "b"].map(|name| sends.iter().filter(|(child, _)| *child == name).map(|(_, kind)| *kind).collect())
    }

    fn take_child_sends(&self) -> Vec<(&'static str, &'static str)> {
      super::take_observation(self.system.executor_for_test())
        .expect("the observation was armed")
        .into_iter()
        .filter_map(|(target, message)| {
          let name = if target == self.a {
            "a"
          } else if target == self.b {
            "b"
          } else {
            return None;
          };
          let kind = match message {
            | SystemMessage::Suspend => "Suspend",
            | SystemMessage::Recreate { .. } => "Recreate",
            | SystemMessage::Terminate => "Terminate",
            | other => panic!("unexpected system message to {name}: {other:?}"),
          };
          Some((name, kind))
        })
        .collect()
    }

    fn assert_both_stop(&mut self) {
      self.system.run_until_idle();
      assert!(self.system.is_actor_terminated(&self.a));
      assert!(self.system.is_actor_terminated(&self.b));
    }
  }

  fn one_restart_for_all() -> SupervisorStrategy {
    SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded)
  }

  fn exhaust_sibling_history(order: [&'static str; 2], failed_name: &str) {
    let mut siblings = Siblings::new(order, one_restart_for_all());
    let failed = if failed_name == "a" { siblings.a.clone() } else { siblings.b.clone() };
    assert_eq!(siblings.counts(), [0, 0]);
    siblings.decide_after_failure(&failed);
    siblings.system.run_until_idle();
    assert_eq!(siblings.counts(), [1, 1]);
    siblings.decide_after_failure(&failed);
    let after = siblings.counts();
    siblings.assert_both_stop();
    assert_eq!(after, [2, 1], "the first refusal must leave b's history untouched");
  }

  #[test]
  fn issue333_history_short_circuits_at_a_when_a_fails() {
    exhaust_sibling_history(["b", "a"], "a");
  }

  #[test]
  fn issue333_history_short_circuits_at_a_when_b_fails() {
    exhaust_sibling_history(["b", "a"], "b");
  }

  #[test]
  fn issue333_history_control_with_names_already_in_order() {
    exhaust_sibling_history(["a", "b"], "a");
  }

  #[test]
  fn issue333_restart_sends_follow_name_order_when_a_fails() {
    let mut siblings = Siblings::new(["b", "a"], one_restart_for_all());
    let since = siblings.hooks_so_far();
    let sends = siblings.decide_after_failure(&siblings.a.clone());
    assert_eq!(Siblings::per_child(&sends), [alloc::vec!["Recreate"], alloc::vec!["Suspend", "Recreate"]]);
    siblings.system.run_until_idle();
    assert_eq!(siblings.hook_order("pre_restart", since), ["a", "b"]);
  }

  #[test]
  fn issue333_restart_sends_follow_name_order_when_b_fails() {
    let mut siblings = Siblings::new(["b", "a"], one_restart_for_all());
    let since = siblings.hooks_so_far();
    let sends = siblings.decide_after_failure(&siblings.b.clone());
    assert_eq!(Siblings::per_child(&sends), [alloc::vec!["Suspend", "Recreate"], alloc::vec!["Recreate"]]);
    siblings.system.run_until_idle();
    assert_eq!(siblings.hook_order("pre_restart", since), ["a", "b"]);
  }

  #[test]
  fn issue333_exhausted_permission_sends_terminate_to_all_in_name_order() {
    let mut siblings = Siblings::new(["b", "a"], one_restart_for_all());
    let failed = siblings.a.clone();
    siblings.decide_after_failure(&failed);
    siblings.system.run_until_idle();
    let since = siblings.hooks_so_far();
    let sends = siblings.decide_after_failure(&failed);
    siblings.assert_both_stop();
    assert_eq!(siblings.hook_order("post_stop", since), ["a", "b"]);
    assert_eq!(Siblings::per_child(&sends), [alloc::vec!["Terminate"], alloc::vec!["Terminate"]]);
  }

  fn spawn_supervised_pair(name: &str, strategy: SupervisorStrategy) -> (ActorSystem, ActorRef, ActorRef) {
    let mut system = with_catcher(name);
    let log = new_log();
    let child_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
    let child_props = Node::new("child", &log).failing_on("boom").props();
    let parent = system.actor_of(Props::new({
      let child_slot = Arc::clone(&child_slot);
      move || {
        struct SupervisedParent {
          strategy: SupervisorStrategy,
          child_props: Props,
          child_slot: Arc<Mutex<Option<ActorRef>>>,
        }
        impl Actor for SupervisedParent {
          fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
            let child = context.actor_of(self.child_props.clone(), "child").expect("parent starts its child");
            *self.child_slot.lock().unwrap() = Some(child);
            Ok(())
          }
          fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
            Ok(())
          }
          fn supervisor_strategy(&self) -> SupervisorStrategy {
            self.strategy.clone()
          }
        }
        SupervisedParent {
          strategy: strategy.clone(),
          child_props: child_props.clone(),
          child_slot: Arc::clone(&child_slot),
        }
      }
    }));
    system.run_until_idle();
    let child = child_slot.lock().unwrap().clone().expect("parent created child");
    (system, parent, child)
  }

  fn child_restart_count(_system: &ActorSystem, parent: &ActorRef, child: &ActorRef) -> u32 {
    parent
      .children_hub()
      .expect("the parent has child records")
      .child_restart_count_for_test(child)
      .expect("the child is registered")
  }

  fn run_parent_decision_after_child_failure(system: &mut ActorSystem, parent: &ActorRef, child: &ActorRef) {
    child.tell("boom", child.clone());
    assert!(system.run_one(), "the child ran the failing message");
    parent.tell("tick", parent.clone());
    assert!(system.run_one(), "the parent handled Failed before the child processed Terminate");
  }

  #[test]
  fn issue485_unwindowed_one_for_one_records_refused_retry_in_history() {
    let (mut system, parent, child) = spawn_supervised_pair("Issue485OneForOne", SupervisorStrategy::one_for_one(1));
    assert_eq!(child_restart_count(&system, &parent, &child), 0);

    run_parent_decision_after_child_failure(&mut system, &parent, &child);
    system.run_until_idle();
    assert_eq!(child_restart_count(&system, &parent, &child), 1);

    run_parent_decision_after_child_failure(&mut system, &parent, &child);
    let count_after_refusal = child_restart_count(&system, &parent, &child);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&child));
    assert_eq!(count_after_refusal, 2);
  }

  #[test]
  fn issue485_unwindowed_one_for_one_with_restart_decider_records_refused_retry() {
    let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Restart);
    let (mut system, parent, child) = spawn_supervised_pair("Issue485CustomDecider", strategy);

    run_parent_decision_after_child_failure(&mut system, &parent, &child);
    system.run_until_idle();
    assert_eq!(child_restart_count(&system, &parent, &child), 1);

    run_parent_decision_after_child_failure(&mut system, &parent, &child);
    let count_after_refusal = child_restart_count(&system, &parent, &child);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&child));
    assert_eq!(count_after_refusal, 2);
  }

  #[test]
  fn issue485_unwindowed_one_for_one_boundary_cases_do_not_increment_history() {
    // Zero limit: denies without incrementing history.
    let (mut system, parent, child) = spawn_supervised_pair("Issue485ZeroLimit", SupervisorStrategy::one_for_one(0));
    run_parent_decision_after_child_failure(&mut system, &parent, &child);
    let zero_count = child_restart_count(&system, &parent, &child);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&child));
    assert_eq!(zero_count, 0);

    // Custom decider returning Stop: skips restart permission and leaves history at 0.
    let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Stop);
    let (mut system, parent, child) = spawn_supervised_pair("Issue485DeciderStop", strategy);
    run_parent_decision_after_child_failure(&mut system, &parent, &child);
    let stop_count = child_restart_count(&system, &parent, &child);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&child));
    assert_eq!(stop_count, 0);

    // Unlimited without window: restarts without incrementing history.
    let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded);
    let (mut system, parent, child) = spawn_supervised_pair("Issue485Unlimited", strategy);
    run_parent_decision_after_child_failure(&mut system, &parent, &child);
    system.run_until_idle();
    assert!(!system.is_actor_terminated(&child));
    assert_eq!(child_restart_count(&system, &parent, &child), 0);
  }

  #[test]
  fn issue485_top_level_unwindowed_one_for_one_records_refused_retry_in_cell_history() {
    let mut system = with_catcher("Issue485TopLevel");
    system.executor_for_test().set_guardian_strategy(SupervisorStrategy::one_for_one(1));
    let child = system.actor_of(Props::new(|| {
      struct TopLevelWithGrandchild;
      impl Actor for TopLevelWithGrandchild {
        fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
          context.actor_of(Props::empty(), "grandchild").expect("top-level actor starts a grandchild");
          Ok(())
        }
        fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
          assert!(message.downcast_ref::<&str>() != Some(&"boom"), "top-level fails on boom");
          Ok(())
        }
      }
      TopLevelWithGrandchild
    }));
    system.run_until_idle();

    child.tell("boom", child.clone());
    system.run_until_idle();
    let executor = system.executor_for_test();
    let after_first = executor.user_children.child_restart_count_for_test(&child).unwrap();
    assert_eq!(after_first, 1);

    child.tell("boom", child.clone());
    assert!(system.run_one(), "the top-level actor ran its second failing message");
    let executor = system.executor_for_test();
    let decision = ManualExecutor::pop(&executor.manual).expect("the top-level failure awaits /user");
    assert!(matches!(*decision.0, super::ManualTask::UserGuardianFailure { .. }));
    run_popped_task(executor, decision);
    let after_refusal = executor.user_children.child_restart_count_for_test(&child).unwrap();
    system.run_until_idle();
    assert!(system.is_actor_terminated(&child));
    assert_eq!(after_refusal, 2);
  }

  #[test]
  fn issue333_explicit_stop_sends_in_name_order_without_consuming_permission() {
    let decisions = AtomicUsize::new(0);
    let strategy = one_restart_for_all().with_decider(move |_, _| match decisions.fetch_add(1, Ordering::SeqCst) {
      | 0 => Directive::Restart,
      | _ => Directive::Stop,
    });
    let mut siblings = Siblings::new(["b", "a"], strategy);
    let failed = siblings.b.clone();
    siblings.decide_after_failure(&failed);
    siblings.system.run_until_idle();
    let before_stop = siblings.counts();
    assert_eq!(before_stop, [1, 1]);
    let since = siblings.hooks_so_far();
    let sends = siblings.decide_after_failure(&failed);
    let after_stop = siblings.counts();
    siblings.assert_both_stop();
    assert_eq!(siblings.hook_order("post_stop", since), ["a", "b"]);
    assert_eq!(after_stop, before_stop, "explicit Stop must not ask for restart permission");
    assert_eq!(Siblings::per_child(&sends), [alloc::vec!["Terminate"], alloc::vec!["Terminate"]]);
  }

  #[test]
  fn issue333_child_terminated_hook_receives_siblings_in_name_order() {
    let mut system = with_catcher("TerminatedSiblingOrder");
    let log = new_log();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&observed);
    let strategy = SupervisorStrategy::default_strategy().with_child_terminated(move |_, child, siblings| {
      sink.lock().unwrap().push((child.clone(), siblings.to_vec()));
    });
    let parent = system.actor_of(Node::new("parent", &log).supervising_with(strategy).props());
    let [b, a, c] = ["b", "a", "c"]
      .map(|name| spawn(&system, &parent, &Node::new(name, &log), SupervisorStrategy::default_strategy()));
    system.run_until_idle();

    system.stop(&c);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&c));
    assert!(!system.is_actor_terminated(&a));
    assert!(!system.is_actor_terminated(&b));
    let observed = mem::take(&mut *observed.lock().unwrap());
    let [(terminated, siblings)] = observed.as_slice() else {
      panic!("expected one child-terminated hook, got {observed:?}");
    };
    assert_eq!(terminated, &c);
    let names: Vec<_> = siblings.iter().map(|sibling| String::from(sibling.path().name())).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(siblings.as_slice(), [a, b]);
  }

  #[test]
  fn issue333_ordinary_parent_stop_goes_by_name() {
    let mut siblings = Siblings::new(["b", "a"], one_restart_for_all());
    {
      let executor = siblings.system.executor_for_test();
      assert_eq!(executor.children_of(&siblings.parent), [siblings.a.clone(), siblings.b.clone()]);
    }
    let since = siblings.hooks_so_far();
    arm_observation(siblings.system.executor_for_test());
    siblings.system.stop(&siblings.parent);
    observed_run_until_idle(&mut siblings.system);
    siblings.assert_both_stop();
    assert!(siblings.system.is_actor_terminated(&siblings.parent));
    assert_eq!(Siblings::per_child(&siblings.take_child_sends()), [alloc::vec!["Terminate"], alloc::vec!["Terminate"]]);
    assert_eq!(siblings.hook_order("post_stop", since), ["a", "b"]);
  }

  #[test]
  fn issue333_top_level_enumeration_keeps_its_existing_name_order() {
    let mut system = with_catcher("TopLevelOrder");
    let [b, a] =
      ["b", "a"].map(|name| system.try_actor_of(Props::empty(), Some(name)).expect("the top-level name is available"));
    system.run_until_idle();
    assert_eq!(system.resolve_actor_ref(&a.path()), a);
    assert_eq!(system.resolve_actor_ref(&b.path()), b);
    assert_eq!(system.executor_for_test().top_level_actors(), [a, b]);
  }

  /// Runs the system until idle and returns, in order, whose run each run of
  /// `named`'s mailboxes was. A child's run is reserved by the first message
  /// that reaches its idle mailbox, so this is the order of a parent's sends
  /// across its idle children. The first run of `held` goes at once; its later
  /// runs wait until nothing else is left, so the children have handled what
  /// the first run sent them before the later runs send them more. The second
  /// list holds what was reserved from then on.
  fn reserved_runs(
    system: &mut ActorSystem,
    named: &[(&'static str, &ActorRef)],
    held: Option<&ActorRef>,
  ) -> [Vec<&'static str>; 2] {
    let mut reserved = [Vec::new(), Vec::new()];
    Executor::lend(system.executor_for_test(), |executor| {
      let mailboxes: Vec<_> =
        named.iter().filter_map(|(name, actor)| executor.mailbox_of(actor).map(|mailbox| (*name, mailbox))).collect();
      let held_mailbox = held.and_then(|actor| executor.mailbox_of(actor));
      let mut held_ran = false;
      let mut aside = Vec::new();
      let mut phase = 0;
      loop {
        let polled = executor.take_one_from_boundary();
        let Some((task, turn)) = ManualExecutor::pop(&executor.manual) else {
          if polled {
            continue;
          }
          if aside.is_empty() {
            return;
          }
          phase = 1;
          for task in mem::take(&mut aside) {
            executor.manual.submit(task);
          }
          continue;
        };
        if let super::ManualTask::Run(run) = &*task {
          if phase == 0 && held_mailbox.as_ref().is_some_and(|mailbox| run.is_for(mailbox)) {
            if held_ran {
              aside.push(task.into_parts().1);
              continue;
            }
            held_ran = true;
          }
          reserved[phase].extend(mailboxes.iter().find(|(_, mailbox)| run.is_for(mailbox)).map(|(name, _)| *name));
        }
        run_popped_task(executor, (task, turn));
      }
    });
    reserved
  }

  /// A parent that fails on `"boom"` and keeps every default hook.
  struct DefaultHooks;

  impl Actor for DefaultHooks {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "the parent fails");
      Ok(())
    }
  }

  /// A parent made by `parent` under `grand`, or at the top, with the
  /// children `b` and then `a`.
  fn parent_of_b_then_a(system: &mut ActorSystem, parent: Props, grand: Option<&ActorRef>) -> [ActorRef; 3] {
    let log = new_log();
    let parent = match grand {
      | Some(grand) => {
        system.downgrade().spawn_child(grand, parent, Some("parent"), SupervisorStrategy::default_strategy())
      },
      | None => system.actor_of(parent),
    };
    let [b, a] =
      ["b", "a"].map(|name| spawn(system, &parent, &Node::new(name, &log), SupervisorStrategy::default_strategy()));
    system.run_until_idle();
    assert_eq!(system.executor_for_test().children_of(&parent), [a.clone(), b.clone()]);
    [parent, a, b]
  }

  #[test]
  fn issue1222_default_pre_restart_stops_the_children_in_name_order() {
    let mut system = with_catcher("DefaultPreRestartOrder");
    let [parent, a, b] = parent_of_b_then_a(&mut system, Props::new(|| DefaultHooks), None);
    parent.tell("boom", parent.clone());
    // The failure suspends a and b; the restart's default pre_restart then
    // stops them.
    let [suspended, stopped] = reserved_runs(&mut system, &[("a", &a), ("b", &b)], Some(&parent));
    assert_eq!((suspended, stopped), (alloc::vec!["a", "b"], alloc::vec!["a", "b"]));
    assert!(system.is_actor_terminated(&a) && system.is_actor_terminated(&b));
  }

  #[test]
  fn issue1222_a_restart_suspends_and_recreates_the_children_it_keeps_in_name_order() {
    let mut system = with_catcher("SurvivorOrder");
    let log = new_log();
    let keeping = Node::new("parent", &log).failing_on("boom").on_pre_restart(|_| {});
    let [parent, a, b] = parent_of_b_then_a(&mut system, keeping.props(), None);
    parent.tell("boom", parent.clone());
    let [suspended, recreated] = reserved_runs(&mut system, &[("a", &a), ("b", &b)], Some(&parent));
    assert_eq!((suspended, recreated), (alloc::vec!["a", "b"], alloc::vec!["a", "b"]));
    assert!(!system.is_actor_terminated(&a) && !system.is_actor_terminated(&b));
  }

  #[test]
  fn issue1222_a_resume_suspends_and_resumes_the_children_in_name_order() {
    let mut system = with_catcher("ResumeOrder");
    let log = new_log();
    let resuming = SupervisorStrategy::one_for_one(10).with_decider(|_, _| Directive::Resume);
    let grand = system.actor_of(Node::new("grand", &log).supervising_with(resuming).props());
    let failing = Node::new("parent", &log).failing_on("boom");
    let [parent, a, b] = parent_of_b_then_a(&mut system, failing.props(), Some(&grand));
    parent.tell("boom", parent.clone());
    let [suspended, resumed] = reserved_runs(&mut system, &[("a", &a), ("b", &b)], Some(&parent));
    assert_eq!((suspended, resumed), (alloc::vec!["a", "b"], alloc::vec!["a", "b"]));
  }

  #[test]
  fn issue1222_a_suspend_from_the_grandparent_reaches_the_children_in_name_order() {
    let mut system = with_catcher("FaultSuspendOrder");
    let log = new_log();
    let all = SupervisorStrategy::all_for_one(10, RestartWindow::Unbounded);
    let grand = system.actor_of(Node::new("grand", &log).supervising_with(all).props());
    let sibling =
      spawn(&system, &grand, &Node::new("sibling", &log).failing_on("boom"), SupervisorStrategy::default_strategy());
    let keeping = Node::new("parent", &log).on_pre_restart(|_| {});
    let [_parent, a, b] = parent_of_b_then_a(&mut system, keeping.props(), Some(&grand));
    sibling.tell("boom", sibling.clone());
    // The grandparent's all-for-one restart sends the parent a Suspend and
    // then a Recreate, which one run of the parent handles: its faultSuspend
    // reserves the runs of a and b, so the Recreate after it reserves none.
    let [suspended, after] = reserved_runs(&mut system, &[("a", &a), ("b", &b)], None);
    assert_eq!((suspended, after), (alloc::vec!["a", "b"], Vec::<&str>::new()));
  }

  #[test]
  fn issue1230_a_stop_sends_terminate_to_the_children_in_name_order() {
    let mut system = with_catcher("StopOrder");
    let log = new_log();
    let [parent, a, b] = parent_of_b_then_a(&mut system, Node::new("parent", &log).props(), None);
    system.stop(&parent);
    let [stopped, after] = reserved_runs(&mut system, &[("a", &a), ("b", &b)], None);
    assert_eq!((stopped, after), (alloc::vec!["a", "b"], Vec::<&str>::new()));
    assert!(system.is_actor_terminated(&parent));
  }

  /// A parent whose first start spawns `b` and then `a` and fails.
  struct SpawnsBThenAAndFailsToStart {
    attempts: Arc<AtomicUsize>,
    log: Log,
  }

  impl Actor for SpawnsBThenAAndFailsToStart {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      if self.attempts.fetch_add(1, Ordering::SeqCst) > 0 {
        return Ok(());
      }
      for name in ["b", "a"] {
        context.actor_of(Node::new(name, &self.log).props(), name).expect("the name is free");
      }
      panic!("the first start fails");
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  #[test]
  fn issue1230_a_retried_start_stops_the_children_of_the_failed_attempt_in_name_order() {
    let mut system = with_catcher("RetriedStartOrder");
    let log = new_log();
    let attempts = Arc::new(AtomicUsize::new(0));
    let grand = system.actor_of(Props::empty());
    let failing = Props::new({
      let (attempts, log) = (Arc::clone(&attempts), Arc::clone(&log));
      move || SpawnsBThenAAndFailsToStart { attempts: Arc::clone(&attempts), log: Arc::clone(&log) }
    });
    let restarting = SupervisorStrategy::one_for_one(10).with_decider(|_, _| Directive::Restart);
    let parent = system.downgrade().spawn_child(&grand, failing, Some("parent"), restarting);
    system.run_until_idle();
    assert_eq!(attempts.load(Ordering::SeqCst), 2, "the start was retried once");
    assert!(!system.is_actor_terminated(&parent));
    let stops: Vec<_> = entries(&log).into_iter().filter(|entry| entry.ends_with(":post_stop")).collect();
    assert_eq!(stops, ["a:post_stop", "b:post_stop"]);
  }

  // The `/system` guardian with `strategy` for its children. It has no
  // mailbox, so it decides a failure in the run of the child that failed.
  fn system_guardian_deciding_with(executor: &Executor, strategy: SupervisorStrategy) -> ActorRef {
    let guardian = executor.system_guardian.clone();
    executor.register_parent_strategy(guardian.clone(), strategy);
    guardian
  }

  // A strategy whose decider panics, and counts how often it was asked.
  fn panicking_decider(asked: &Arc<AtomicUsize>) -> SupervisorStrategy {
    let asked = Arc::clone(asked);
    SupervisorStrategy::one_for_one(10).with_decider(move |_, _| {
      asked.fetch_add(1, Ordering::SeqCst);
      panic!("the decider fails");
    })
  }

  // ----- the start

  #[test]
  fn actor_of_returns_before_pre_start_runs() {
    let mut system = with_catcher("Stage4aCreate");
    let log = new_log();
    let actor = system.actor_of(Node::new("a", &log).props());

    assert!(entries(&log).is_empty(), "pre_start ran inside actor_of");
    assert!(!system.is_actor_terminated(&actor), "a child that has not started yet is alive");
    system.run_until_idle();
    assert_eq!(entries(&log), ["a:pre_start"]);
  }

  #[test]
  fn a_name_is_taken_when_the_child_is_created() {
    let mut system = with_catcher("Stage4aName");
    let log = new_log();
    let parent = system.actor_of(Node::new("p", &log).props());
    let first =
      system.downgrade().try_spawn_child(&parent, Props::empty(), Some("kid"), SupervisorStrategy::default_strategy());
    let second =
      system.downgrade().try_spawn_child(&parent, Props::empty(), Some("kid"), SupervisorStrategy::default_strategy());

    assert!(first.is_ok());
    assert!(second.is_err(), "the name of a child that has not started yet was free");
  }

  #[test]
  fn an_actor_attached_after_a_poison_pill_to_the_user_guardian_starts_before_the_guardian_stops() {
    let mut system = with_catcher("Stage4aAttachAfterPoisonPill");
    let log = new_log();
    let user = ActorPath::from_string("fraktor://Stage4aAttachAfterPoisonPill")
      .expect("the root of the system")
      .with_child("user");
    let user = system.resolve_actor_ref(&user);
    user.tell(PoisonPill, system.dead_letters());
    let actor = system.actor_of(Node::new("a", &log).props());
    system.run_until_idle();

    // The guardian takes the `Supervise` of the attached actor, a system
    // message, before the `PoisonPill` it was sent first
    // (`ActorCell.scala:520-554`), so the actor starts before the guardian
    // stops it.
    assert_eq!(entries(&log), ["a:pre_start", "a:post_stop"]);
    assert!(system.is_actor_terminated(&actor));
    assert!(system.is_terminated());
  }

  #[test]
  fn a_child_stopped_right_after_its_creation_starts_and_then_stops() {
    let mut system = with_catcher("Stage4aCreateThenStop");
    let log = new_log();
    let actor = system.actor_of(Node::new("a", &log).props());
    system.stop(&actor);
    actor.tell("hello", actor.clone());
    system.run_until_idle();

    // The actor is attached, so `/user` takes its `Supervise` (a system
    // message) before the `StopChild` that `system.stop` queued as a normal
    // message (`ActorSystem.scala:944-958`, `:970-979`). In the same turn the
    // guardian starts the actor and then stops it, so the actor's first run
    // takes `Create` and `Terminate` before the message it was sent.
    assert_eq!(entries(&log), ["a:pre_start", "a:post_stop"]);
    assert!(system.is_actor_terminated(&actor));
  }

  // ----- the stop (T1 to T5)

  // Tells its parent a message from its `post_stop`, and records whether the
  // parent had stopped then.
  struct TellsTheParentWhenItStops {
    parent: ActorRef,
    log: Log,
  }

  impl Actor for TellsTheParentWhenItStops {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let stopped = context.is_terminated(&self.parent);
      self.log.lock().unwrap().push(format!("child:post_stop, parent stopped {stopped}"));
      context.tell(&self.parent, "late");
      Ok(())
    }
  }

  #[test]
  fn a_parent_waits_suspended_for_its_children_and_stops_after_them() {
    let mut system = with_catcher("Stage4aT1T2");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let parent = system.actor_of(Node::new("parent", &log).props());
    let (to, child_log) = (parent.clone(), Arc::clone(&log));
    let child = system.downgrade().spawn_child(
      &parent,
      Props::new(move || TellsTheParentWhenItStops { parent: to.clone(), log: Arc::clone(&child_log) }),
      Some("child"),
      SupervisorStrategy::default_strategy(),
    );
    system.run_until_idle();

    // The guardian takes the `StopChild` first (`ActorSystem.scala:970-979`),
    // so the message below lands while the parent is already stopping.
    system.stop(&parent);
    system.run_one();
    parent.tell("during", parent.clone());
    system.run_until_idle();

    // T1: the parent is still open while its child stops, and takes no
    // normal message while it waits. T2: its `post_stop` runs after the
    // child's.
    assert_eq!(entries(&log), ["parent:pre_start", "child:post_stop, parent stopped false", "parent:post_stop"]);
    assert_eq!(entries(&dead), ["during", "late"]);
    assert!(system.is_actor_terminated(&parent));
    assert!(system.is_actor_terminated(&child));
  }

  // Records, when a `Terminated` reaches it, whether the watched actor is
  // already gone, and whether the name the watched child held is free again.
  struct WatchingParent {
    log: Log,
  }

  impl Actor for WatchingParent {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let child = context.actor_of(Props::empty(), "kid").expect("the name is free");
      context.watch(&child);
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(notice) = message.downcast_ref::<Terminated>() {
        let gone = context.is_terminated(notice.target());
        let reused = context.actor_of(Props::empty(), "kid").is_ok();
        self.log.lock().unwrap().push(format!("terminated, gone {gone}, name free {reused}"));
      } else if message == "stop kid" {
        context.stop_children();
      };
      Ok(())
    }
  }

  #[test]
  fn a_watching_parent_learns_of_its_childs_end_before_the_terminated() {
    let mut system = with_catcher("Stage4aT3T4");
    let log = new_log();
    let observed = Arc::clone(&log);
    let parent = system.actor_of(Props::new(move || WatchingParent { log: Arc::clone(&observed) }));
    system.run_until_idle();

    parent.tell("stop kid", parent.clone());
    system.run_until_idle();

    // T3: the watched child has closed when the notice comes. T4: its
    // parent has handled its `ChildTerminated` before the `Terminated`, so
    // the name is free again.
    assert_eq!(entries(&log), ["terminated, gone true, name free true"]);
  }

  // Asks to stop after a reply on its first message.
  struct RepliesWhenItStops {
    reply_to: ActorRef,
  }

  impl Actor for RepliesWhenItStops {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      context.stop_and_reply_after_termination(self.reply_to.clone(), "reply");
      Ok(())
    }
  }

  #[test]
  fn the_termination_callbacks_and_the_reply_come_after_the_notices() {
    let mut system = with_catcher("Stage4aT5");
    let log = new_log();
    let (watch_log, reply_log, callback_log) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));
    let watcher = system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<Terminated>().is_some() {
        watch_log.lock().unwrap().push(String::from("terminated"));
      }
    });
    let reply_to = system.function_ref("reply-to", move |_: Option<&ActorRef>, message: Message| {
      if message == "reply" {
        reply_log.lock().unwrap().push(String::from("reply"));
      }
    });
    let actor = system.actor_of(Props::new(move || RepliesWhenItStops { reply_to: reply_to.clone() }));
    let watched = actor.clone();
    system.downgrade().on_termination(move |stopped| {
      if *stopped == watched {
        callback_log.lock().unwrap().push(String::from("callback"));
      }
    });
    system.watch(&watcher, &actor);

    actor.tell("go", actor.clone());
    system.run_until_idle();

    assert_eq!(entries(&log), ["terminated", "callback", "reply"]);
  }

  #[test]
  fn a_stopping_actor_gets_no_terminated_of_an_actor_it_watched() {
    let mut system = with_catcher("Stage4aUnwatch");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let watched = system.actor_of(Node::new("watched", &log).props());
    let parent = system.actor_of(Node::new("parent", &log).props());
    spawn(&system, &parent, &Node::new("child", &log), SupervisorStrategy::default_strategy());
    system.watch(&parent, &watched);
    system.run_until_idle();

    // The parent waits for its child, and the watched actor stops in the
    // meantime: the parent's `Terminate` has removed its watch (T1).
    system.stop(&parent);
    system.stop(&watched);
    system.run_until_idle();

    assert!(system.is_actor_terminated(&parent));
    assert!(system.is_actor_terminated(&watched));
    assert!(entries(&dead).is_empty(), "a notice reached the stopping parent: {:?}", entries(&dead));
  }

  // Sends a message to `peer` when the instance is dropped.
  struct SendsWhenDropped {
    peer: ActorRef,
  }

  impl Actor for SendsWhenDropped {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  impl Drop for SendsWhenDropped {
    fn drop(&mut self) {
      self.peer.tell("dropped", self.peer.clone());
    }
  }

  #[test]
  fn the_run_that_closes_an_actor_drops_it_after_the_stop() {
    let mut system = with_catcher("Stage4aDrop");
    let log = new_log();
    let peer = system.actor_of(Node::new("peer", &log).props());
    let actor = system.actor_of(Props::new(move || SendsWhenDropped { peer: peer.clone() }));
    system.run_until_idle();

    system.stop(&actor);
    system.run_until_idle();

    // The cell is dropped by the run that handled the `Terminate`, outside
    // the mailbox's lock (design of #234, section 11.6, L3): its `Drop`
    // reaches another actor.
    assert!(system.is_actor_terminated(&actor));
    assert_eq!(entries(&log), ["peer:pre_start", "peer:dropped"]);
  }

  #[test]
  fn a_second_stop_does_nothing() {
    let mut system = with_catcher("Stage4aStopTwice");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let notices = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&notices);
    let watcher = system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<Terminated>().is_some() {
        counted.fetch_add(1, Ordering::SeqCst);
      }
    });
    let actor = system.actor_of(Node::new("a", &log).props());
    system.watch(&watcher, &actor);
    system.stop(&actor);
    system.stop(&actor);
    system.run_until_idle();
    system.stop(&actor);
    system.run_until_idle();

    assert_eq!(entries(&log), ["a:pre_start", "a:post_stop"]);
    assert_eq!(notices.load(Ordering::SeqCst), 1);
    assert!(entries(&dead).is_empty());
  }

  // ----- the restart waits for the children it stopped

  #[test]
  fn a_restart_takes_no_message_until_the_children_it_stopped_have_gone() {
    let mut system = with_catcher("Stage4aRecreation");
    let log = new_log();
    let guardian = system.actor_of(Props::empty());
    let parent =
      spawn(&system, &guardian, &Node::new("parent", &log).failing_on("boom"), SupervisorStrategy::default_strategy());
    let child = spawn(&system, &parent, &Node::new("child", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    parent.tell("boom", parent.clone());
    parent.tell("after", parent.clone());
    system.run_until_idle();

    let log = entries(&log);
    assert!(position(&log, "child:post_stop") < position(&log, "parent:post_restart"), "{log:?}");
    assert!(position(&log, "parent:post_restart") < position(&log, "parent:after"), "{log:?}");
    assert!(system.is_actor_terminated(&child));
    assert!(!system.is_actor_terminated(&parent));
  }

  #[test]
  fn an_all_for_one_sibling_takes_no_message_while_its_restart_waits() {
    let mut system = with_catcher("Stage4aAllForOne");
    let log = new_log();
    let guardian = system.actor_of(Props::empty());
    let all_for_one = SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded);
    let failing = spawn(&system, &guardian, &Node::new("a", &log).failing_on("boom"), all_for_one.clone());
    let sibling = spawn(&system, &guardian, &Node::new("b", &log), all_for_one);
    spawn(&system, &sibling, &Node::new("b-child", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    failing.tell("boom", failing.clone());
    // The first `run_one` delivers `boom` to `a`, whose `Failed` then waits in
    // the guardian's mailbox. The guardian's run takes that `Failed` and the
    // ordinary `tick` behind it, so the second `run_one` returns once the
    // all-for-one decision has sent `b` its `Suspend` and `Recreate`, before
    // `b` has handled them.
    assert!(system.run_one(), "the failing run of `a` did not run");
    guardian.tell("tick", guardian.clone());
    assert!(system.run_one(), "the guardian's run did not run");
    assert!(!entries(&log).contains(&String::from("b:post_restart")), "{:?}", entries(&log));
    // `m` reaches `b` while it waits to restart, behind its `Suspend`
    // (design of #234, section 11.13.18 item 3).
    sibling.tell("m", sibling.clone());
    system.run_until_idle();

    let log = entries(&log);
    assert!(position(&log, "b-child:post_stop") < position(&log, "b:post_restart"), "{log:?}");
    assert!(position(&log, "b:post_restart") < position(&log, "b:m"), "{log:?}");
    assert!(log.contains(&String::from("a:post_restart")), "{log:?}");
  }

  // ----- the child's termination held while the restart is pending (#1413)

  struct HeldRestart {
    system: ActorSystem,
    log: Log,
    parent: ActorRef,
    child: ActorRef,
  }

  // Fails a parent with one live child, then runs one mailbox task at a time
  // until the parent's restart waits for the child (Pekko's
  // `setChildrenTerminationReason(Recreation)`). The child's `Terminate` is
  // still queued, so its termination is held.
  fn hold_the_child_until_the_restart_is_pending(name: &str) -> HeldRestart {
    let mut system = with_catcher(name);
    let log = new_log();
    let guardian = system.actor_of(Props::empty());
    let parent =
      spawn(&system, &guardian, &Node::new("parent", &log).failing_on("boom"), SupervisorStrategy::default_strategy());
    let child = spawn(&system, &parent, &Node::new("child", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    parent.tell("boom", parent.clone());
    let pending = |_system: &ActorSystem| parent.children_hub().is_some_and(|hub| hub.waits_for_children());
    for _ in 0..16 {
      if pending(&system) {
        break;
      }
      assert!(run_one_task(&system), "the parent's restart never waited for its child");
    }
    assert!(pending(&system), "the parent's restart is not pending");
    assert!(!system.is_actor_terminated(&child), "the child's termination is not held");
    assert_eq!(system.executor_for_test().suspend_count_of(&parent), Some(1));
    assert_eq!(entries(&log), ["parent:pre_start", "child:pre_start", "parent:pre_restart", "parent:post_stop"]);
    HeldRestart { system, log, parent, child }
  }

  #[test]
  fn a_restart_pending_on_a_held_child_starts_the_replacement_once_after_the_child_ends() {
    let HeldRestart { mut system, log, parent, child } =
      hold_the_child_until_the_restart_is_pending("Issue1413ReplacementOnce");

    system.run_until_idle();
    system.run_until_idle();

    assert!(system.is_actor_terminated(&child));
    assert!(!system.is_actor_terminated(&parent));
    assert_eq!(parent.children_hub().map(|hub| hub.waits_for_children()), Some(false));
    assert_eq!(system.executor_for_test().suspend_count_of(&parent), Some(0));
    assert_eq!(
      entries(&log),
      [
        "parent:pre_start",
        "child:pre_start",
        "parent:pre_restart",
        "parent:post_stop",
        "child:post_stop",
        "parent:post_restart"
      ]
    );
  }

  #[test]
  fn a_probe_sent_while_the_restart_is_pending_reaches_the_replacement_once() {
    let HeldRestart { mut system, log, parent, child } =
      hold_the_child_until_the_restart_is_pending("Issue1413ProbeOnce");

    parent.tell("probe", parent.clone());
    assert!(!entries(&log).contains(&String::from("parent:probe")), "the suspended parent took the probe");
    system.run_until_idle();

    assert!(system.is_actor_terminated(&child));
    assert_eq!(
      entries(&log),
      [
        "parent:pre_start",
        "child:pre_start",
        "parent:pre_restart",
        "parent:post_stop",
        "child:post_stop",
        "parent:post_restart",
        "parent:probe",
      ]
    );
  }

  #[test]
  fn a_stop_while_the_restart_is_pending_starts_no_replacement() {
    let HeldRestart { mut system, log, parent, child } =
      hold_the_child_until_the_restart_is_pending("Issue1413StopWhilePending");
    let dead = dead_letters_of(&mut system);

    parent.tell("probe", parent.clone());
    system.stop(&parent);
    system.run_until_idle();

    // Pekko's `terminate` turns the `Recreation` wait into `Termination`, and
    // `finishTerminate` runs `postStop` on the failed instance once the child
    // has gone (`dungeon/FaultHandling.scala`).
    assert!(system.is_actor_terminated(&child));
    assert!(system.is_actor_terminated(&parent));
    assert_eq!(
      entries(&log),
      [
        "parent:pre_start",
        "child:pre_start",
        "parent:pre_restart",
        "parent:post_stop",
        "child:post_stop",
        "parent:post_stop"
      ]
    );
    assert_eq!(entries(&dead), ["probe"]);
  }

  // ----- one suspend per failure, undone once (section 11.12.6)

  #[test]
  fn a_restarted_actor_takes_the_next_message_with_its_new_instance() {
    let mut system = with_catcher("Stage4aResumeOnRestart");
    let log = new_log();
    let actor = system.actor_of(Node::new("a", &log).failing_on("boom").props());
    actor.tell("boom", actor.clone());
    actor.tell("after", actor.clone());
    system.run_until_idle();

    assert_eq!(entries(&log), ["a:pre_start", "a:pre_restart", "a:post_stop", "a:post_restart", "a:after"]);
  }

  #[test]
  fn a_stopped_actor_hands_the_messages_behind_its_failure_to_dead_letters() {
    let mut system = with_catcher("Stage4aStopOnFailure");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let guardian = system.actor_of(Props::empty());
    let actor =
      spawn(&system, &guardian, &Node::new("a", &log).failing_on("boom"), SupervisorStrategy::stopping_strategy());
    system.run_until_idle();
    actor.tell("boom", actor.clone());
    actor.tell("after", actor.clone());
    system.run_until_idle();

    assert_eq!(entries(&log), ["a:pre_start", "a:post_stop"]);
    assert_eq!(entries(&dead), ["after"]);
  }

  #[test]
  fn a_panicking_decider_resumes_the_child_only_when_its_parent_restarts() {
    for (parent_directive, child_resumed) in [(Directive::Restart, true), (Directive::Stop, false)] {
      let mut system = with_catcher("Stage4aDeciderPanic");
      let dead = dead_letters_of(&mut system);
      let log = new_log();
      let asked = Arc::new(AtomicUsize::new(0));
      let guardian = system.actor_of(Props::empty());
      let decides_parent = SupervisorStrategy::one_for_one(3).with_decider(move |_, _| parent_directive);
      // The parent keeps its children across its restart.
      let parent = spawn(&system, &guardian, &Node::new("parent", &log).on_pre_restart(|_| {}), decides_parent);
      let child = spawn(&system, &parent, &Node::new("child", &log).failing_on("boom"), panicking_decider(&asked));
      system.run_until_idle();

      child.tell("boom", child.clone());
      child.tell("after", child.clone());
      system.run_until_idle();

      assert_eq!(asked.load(Ordering::SeqCst), 1);
      let log = entries(&log);
      assert_eq!(log.contains(&String::from("child:after")), child_resumed, "{parent_directive:?}: {log:?}");
      assert_eq!(entries(&dead) == ["after"], !child_resumed, "{parent_directive:?}: {:?}", entries(&dead));
      assert_eq!(system.is_actor_terminated(&child), !child_resumed);
    }
  }

  // Fails its `pre_start` on the first `failures` attempts.
  struct FailsToStart {
    attempts: Arc<AtomicUsize>,
    failures: usize,
    log: Log,
  }

  impl Actor for FailsToStart {
    fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
      assert!(attempt > self.failures, "the start fails");
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        self.log.lock().unwrap().push(String::from(*text));
      };
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(String::from("post_stop"));
      Ok(())
    }
  }

  fn fails_to_start(attempts: &Arc<AtomicUsize>, failures: usize, log: &Log) -> Props {
    let (attempts, log) = (Arc::clone(attempts), Arc::clone(log));
    Props::new(move || FailsToStart { attempts: Arc::clone(&attempts), failures, log: Arc::clone(&log) })
  }

  #[test]
  fn a_failed_start_that_is_stopped_runs_no_post_stop_and_frees_its_name() {
    let mut system = with_catcher("Stage4aStartStop");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let attempts = Arc::new(AtomicUsize::new(0));
    let guardian = system.actor_of(Props::empty());
    let child = system.downgrade().spawn_child(
      &guardian,
      fails_to_start(&attempts, 1, &log),
      Some("kid"),
      SupervisorStrategy::stopping_strategy(),
    );
    child.tell("hello", child.clone());
    system.run_until_idle();

    assert!(system.is_actor_terminated(&child));
    assert!(entries(&log).is_empty(), "the child without an instance ran post_stop or receive: {:?}", entries(&log));
    assert_eq!(entries(&dead), ["hello"]);
    let again = system.downgrade().try_spawn_child(
      &guardian,
      Props::empty(),
      Some("kid"),
      SupervisorStrategy::default_strategy(),
    );
    assert!(again.is_ok(), "the name of the stopped child is still taken");
  }

  // Creates a child and then fails its `pre_start`.
  struct FailsAfterItsChild(Log);

  impl Actor for FailsAfterItsChild {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.actor_of(Node::new("child", &self.0).props(), "child").expect("the name is free");
      panic!("the start fails");
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      let log = Arc::clone(&self.0);
      SupervisorStrategy::default_strategy()
        .with_child_terminated(move |_, _, _| log.lock().unwrap().push(String::from("hook")))
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  // Pekko calls the hook only while `actor ne null`
  // (`dungeon/FaultHandling.scala:334`).
  #[test]
  fn a_parent_whose_start_failed_runs_no_child_terminated_hook() {
    let mut system = with_catcher("Stage4aHookWithoutInstance");
    let log = new_log();
    let held = Arc::clone(&log);
    let parent = system.actor_of(Props::new(move || FailsAfterItsChild(Arc::clone(&held))));
    system.run_until_idle();

    assert!(system.is_actor_terminated(&parent));
    assert_eq!(entries(&log), ["child:pre_start", "child:post_stop"]);
  }

  #[test]
  fn a_failed_start_of_a_child_that_also_stopped_is_still_decided() {
    let mut system = with_catcher("Stage4aStartFailedAndStopped");
    let log = new_log();
    let attempts = Arc::new(AtomicUsize::new(0));
    let asked = Arc::new(AtomicUsize::new(0));
    let guardian = system.actor_of(Props::empty());
    let parent = spawn(&system, &guardian, &Node::new("parent", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();
    let child = system.downgrade().spawn_child(
      &parent,
      fails_to_start(&attempts, 1, &log),
      Some("kid"),
      panicking_decider(&asked),
    );
    // The `Terminate` waits behind the `Create`: the child fails to start and
    // closes in one run, and its parent decides afterwards.
    system.stop(&child);
    system.run_until_idle();

    assert!(system.is_actor_terminated(&child));
    assert_eq!(asked.load(Ordering::SeqCst), 1, "the failed start of the stopped child was not decided");
    let log = entries(&log);
    assert!(log.contains(&String::from("parent:post_restart")), "the decider panic did not fail the parent: {log:?}");
  }

  // Starts two children in `pre_start`: `c1` fails its first three starts and
  // is restarted, `c2` fails its first start and its decider panics, which
  // restarts the parent while the retry of `c1` is still queued.
  struct StartsTwoFailingChildren {
    c1_attempts: Arc<AtomicUsize>,
    c2_attempts: Arc<AtomicUsize>,
    c1_decisions: Arc<AtomicUsize>,
    restarts: Arc<AtomicUsize>,
    log: Log,
  }

  impl Actor for StartsTwoFailingChildren {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.actor_of(fails_to_start(&self.c1_attempts, 3, &self.log), "c1").expect("c1 is free");
      context.actor_of(fails_to_start(&self.c2_attempts, 1, &self.log), "c2").expect("c2 is free");
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn pre_restart(
      &mut self,
      _context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.restarts.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      let decisions = Arc::clone(&self.c1_decisions);
      SupervisorStrategy::one_for_one(10).with_decider(move |child, _| {
        if child.path().name() == "c1" {
          decisions.fetch_add(1, Ordering::SeqCst);
          Directive::Restart
        } else {
          panic!("the decider fails for c2");
        }
      })
    }
  }

  #[test]
  fn two_queued_creates_retry_a_failed_start_once_per_decision() {
    let mut system = with_catcher("Stage4aTwoCreates");
    let log = new_log();
    let (c1_attempts, c2_attempts) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (c1_decisions, restarts) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let parent = system.actor_of(Props::new({
      let (c1_attempts, c2_attempts) = (Arc::clone(&c1_attempts), Arc::clone(&c2_attempts));
      let (c1_decisions, restarts, log) = (Arc::clone(&c1_decisions), Arc::clone(&restarts), Arc::clone(&log));
      move || StartsTwoFailingChildren {
        c1_attempts: Arc::clone(&c1_attempts),
        c2_attempts: Arc::clone(&c2_attempts),
        c1_decisions: Arc::clone(&c1_decisions),
        restarts: Arc::clone(&restarts),
        log: Arc::clone(&log),
      }
    }));
    system.run_until_idle();

    // c1: the first failure is restarted and its `Recreate` queued; the
    // parent's restart queues a second. Under section 11.13.11 the second
    // `Recreate` restarts the child the first one created, and that restart's
    // default `post_restart` runs `pre_start` again, so c1 attempts one more
    // start than the stage 4a "second Create does nothing" rule gave. Every
    // failure is still decided once, and the child ends up resumed.
    assert_eq!(restarts.load(Ordering::SeqCst), 1);
    assert_eq!(c1_attempts.load(Ordering::SeqCst), 5);
    assert_eq!(c1_decisions.load(Ordering::SeqCst), 3);
    assert_eq!(c2_attempts.load(Ordering::SeqCst), 2);
    assert!(!system.is_actor_terminated(&parent));
    let c1 = system.resolve_actor_ref(&parent.path().with_child("c1"));
    c1.tell("hello", c1.clone());
    system.run_until_idle();
    // The second `Recreate` restarts the created c1, and that restart's
    // `pre_restart` runs the default stop hook once; the resumed child then
    // receives "hello", which shows it is no longer suspended.
    assert_eq!(
      entries(&log),
      ["post_stop", "hello"],
      "the retried child resumes after its restart and receives `hello`"
    );
  }

  // ----- the decision waits while the parent is suspended

  #[test]
  fn a_childs_failure_while_its_parent_waits_is_decided_after_the_restart() {
    let mut system = with_catcher("Stage4aHeldDecision");
    let log = new_log();
    let asked = Arc::new(AtomicUsize::new(0));
    let guardian = system.actor_of(Props::empty());
    let slow = Arc::new(Mutex::new(None::<ActorRef>));
    let to_stop = Arc::clone(&slow);
    let parent_node = Node::new("parent", &log).failing_on("boom").on_pre_restart(move |context| {
      if let Some(child) = to_stop.lock().unwrap().clone() {
        context.stop(&child);
      }
    });
    let parent = spawn(&system, &guardian, &parent_node, SupervisorStrategy::one_for_one(5));
    let a = spawn(&system, &parent, &Node::new("a", &log), SupervisorStrategy::default_strategy());
    *slow.lock().unwrap() = Some(a);
    let b = spawn(&system, &parent, &Node::new("b", &log).failing_on("boom"), panicking_decider(&asked));
    system.run_until_idle();

    // The parent's restart waits for `a`; `b` fails meanwhile, and its
    // decision waits for the restart to finish.
    parent.tell("boom", parent.clone());
    b.tell("boom", b.clone());
    b.tell("after", b.clone());
    system.run_until_idle();

    let log = entries(&log);
    let restarts: Vec<&String> = log.iter().filter(|entry| entry.starts_with("parent:p")).collect();
    assert_eq!(
      restarts,
      ["parent:pre_start", "parent:pre_restart", "parent:post_restart", "parent:pre_restart", "parent:post_restart"],
      "a restart of the parent ran inside another: {log:?}"
    );
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    assert!(log.contains(&String::from("b:after")), "the parent's restart did not resume b: {log:?}");
  }

  // ----- a restart and a stop of the same actor

  // Asks to stop itself on "stop and fail", then fails the same message.
  struct StopsItselfThenFails {
    log: Log,
  }

  impl Actor for StopsItselfThenFails {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.actor_of(Props::empty(), "kid").expect("the name is free");
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let me = context.self_ref();
      context.stop(&me);
      panic!("fails after asking to stop");
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(String::from("post_stop"));
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(String::from("post_restart"));
      Ok(())
    }
  }

  #[test]
  fn a_stopping_actor_that_fails_is_not_restarted() {
    let mut system = with_catcher("Stage4aStopThenFail");
    let log = new_log();
    let observed = Arc::clone(&log);
    let actor = system.actor_of(Props::new(move || StopsItselfThenFails { log: Arc::clone(&observed) }));
    system.run_until_idle();

    actor.tell("stop and fail", actor.clone());
    system.run_until_idle();

    // Pekko's `faultRecreate` restarts only an actor that is not terminating
    // (`isNormal`): the stop goes on and finishes.
    assert_eq!(entries(&log), ["post_stop"]);
    assert!(system.is_actor_terminated(&actor));
  }

  #[test]
  fn an_all_for_one_restart_leaves_a_stopping_sibling_to_its_stop() {
    let mut system = with_catcher("Stage4aAllForOneStopping");
    let log = new_log();
    let guardian = system.actor_of(Props::empty());
    let all_for_one = SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded);
    let failing = spawn(&system, &guardian, &Node::new("a", &log).failing_on("boom"), all_for_one.clone());
    let stopping = spawn(&system, &guardian, &Node::new("b", &log), all_for_one);
    spawn(&system, &stopping, &Node::new("b-child", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    // `b` waits for its child to stop when `a` fails.
    system.stop(&stopping);
    failing.tell("boom", failing.clone());
    system.run_until_idle();

    let log = entries(&log);
    assert!(log.contains(&String::from("a:post_restart")), "{log:?}");
    assert!(!log.contains(&String::from("b:post_restart")), "the stopping sibling was restarted: {log:?}");
    assert!(system.is_actor_terminated(&stopping));
  }

  #[test]
  fn an_all_for_one_restart_leaves_a_sibling_that_has_not_started_to_its_create() {
    let mut system = with_catcher("Stage4aAllForOneUnborn");
    let log = new_log();
    let attempts = Arc::new(AtomicUsize::new(0));
    let guardian = system.actor_of(Props::empty());
    system.run_until_idle();
    let all_for_one =
      SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded).with_decider(|_, _| Directive::Restart);
    // `a` fails its first start, and its parent decides before `b` has
    // handled its `Create`. Every sibling is suspended and recreated, so `b`
    // handles `Create` then `Recreate`: `pre_start` twice, and a `post_restart`
    // that runs the second `pre_start` (section 11.13.5).
    system.downgrade().spawn_child(&guardian, fails_to_start(&attempts, 1, &log), Some("a"), all_for_one.clone());
    let unborn = spawn(&system, &guardian, &Node::new("b", &log).post_restart_runs_pre_start(), all_for_one);
    system.run_until_idle();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
      entries(&log),
      ["b:pre_start", "b:pre_restart", "b:post_stop", "b:post_restart", "b:pre_start"],
      "the sibling that had not started handles its `Create`, then is restarted by the `Recreate`"
    );
    assert!(!system.is_actor_terminated(&unborn));
  }

  // ----- a parent without a cell

  /// Only an actor has children in Pekko (`dungeon/Children.scala:59-66`), and
  /// only an actor has function references (`dungeon/Children.scala:81-95`).
  #[test]
  fn nothing_is_started_below_a_function_reference() {
    let mut system = with_catcher("Stage4aFunctionRefParent");
    let owner = system.actor_of(Props::empty());
    system.run_until_idle();
    let of_an_actor = system.executor_for_test().add_function_ref(&owner, |_, _| {}).as_actor_ref();
    let below_system = system.function_ref("function", |_: Option<&ActorRef>, _: Message| {});
    let weak = system.downgrade();
    let (log, name, strategy) = (new_log(), Some("kid"), SupervisorStrategy::default_strategy);
    let kid = || Node::new("kid", &log).props();
    for parent in [of_an_actor, below_system, system.dead_letters()] {
      let refusal = format!("{} is not an actor, so it cannot have children", parent.path());
      let refused = weak.try_spawn_child(&parent, kid(), name, strategy());
      assert_eq!(refused.unwrap_err().to_string(), refusal);
      let panicked = std_panic::AssertUnwindSafe(|| weak.spawn_child(&parent, kid(), name, strategy()));
      let payload = std_panic::catch_unwind(panicked).unwrap_err();
      assert_eq!(payload.downcast_ref::<String>(), Some(&refusal));
      assert!(weak.try_add_function_ref(&parent, "", |_, _| {}).is_none(), "{} owns no reference", parent.path());
    }
    system.run_until_idle();
    assert_eq!(entries(&log), [""; 0], "no child has started");
  }

  #[test]
  fn a_function_reference_that_has_ended_is_refused_like_an_actor_that_has() {
    let mut system = with_catcher("Stage4aEndedParent");
    let actor = system.actor_of(Props::empty());
    let function = system.function_ref("function", |_: Option<&ActorRef>, _: Message| {});
    system.run_until_idle();
    for parent in [actor, function] {
      system.stop(&parent);
      system.run_until_idle();
      let refused =
        system.downgrade().try_spawn_child(&parent, Props::empty(), None, SupervisorStrategy::default_strategy());
      assert_eq!(refused.unwrap_err().to_string(), "cannot create children while terminating or terminated");
    }
  }

  #[test]
  fn a_child_of_the_system_guardian_frees_its_name_when_it_ends() {
    let mut system = with_catcher("Stage4aSystemGuardianChildName");
    let guardian = system.executor_for_test().system_guardian.clone();
    let start = |system: &ActorSystem| {
      let strategy = SupervisorStrategy::default_strategy();
      system.downgrade().try_spawn_child(&guardian, Props::empty(), Some("kid"), strategy)
    };
    let first = start(&system).unwrap();
    system.run_until_idle();
    assert!(start(&system).is_err(), "the name is taken");
    system.stop(&first);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&first));

    let second = start(&system).unwrap();
    assert_ne!(first, second);
    assert!(system.executor_for_test().children_of(&guardian).contains(&second));
  }

  #[test]
  fn a_child_of_the_system_guardian_whose_decider_panics_is_resumed() {
    let mut system = with_catcher("Stage4aSystemGuardianDecider");
    let log = new_log();
    let asked = Arc::new(AtomicUsize::new(0));
    let guardian = system_guardian_deciding_with(system.executor_for_test(), panicking_decider(&asked));
    let child =
      spawn(&system, &guardian, &Node::new("c", &log).failing_on("boom"), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    child.tell("boom", child.clone());
    child.tell("ping", child.clone());
    system.run_until_idle();

    // The `/system` guardian does not fail in its turn, so nothing restarts it
    // to resume the child: the child is resumed at once, as in stage 3.
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    assert_eq!(entries(&log), ["c:pre_start", "c:ping"]);
    assert!(!system.is_actor_terminated(&child));
  }

  #[test]
  fn inline_decide_queries_parent_non_cell_watching_rather_than_failed_child_cell() {
    let mut system = with_catcher("InlineDecideWatching");
    let observed = Arc::new(Mutex::new(Vec::<bool>::new()));
    let observed_in_decider = Arc::clone(&observed);
    let strategy = SupervisorStrategy::one_for_one(10).with_context_decider(move |ctx, _child, _cause| {
      observed_in_decider.lock().unwrap().push(ctx.is_watching());
      Directive::Resume
    });
    let guardian = system_guardian_deciding_with(system.executor_for_test(), strategy);

    struct SelfWatchingChild;
    impl Actor for SelfWatchingChild {
      fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
        let me = context.self_ref();
        context.watch(&me);
        Ok(())
      }

      fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
        if message.downcast_ref::<&str>().copied() == Some("boom") {
          return Err(ActorError::message("boom"));
        }
        Ok(())
      }
    }

    let child = system.downgrade().spawn_child(
      &guardian,
      Props::new(|| SelfWatchingChild),
      Some("c"),
      SupervisorStrategy::default_strategy(),
    );
    system.run_until_idle();

    // Child watches itself, but parent (/system) does NOT watch child -> must report false.
    child.tell("boom", child.clone());
    system.run_until_idle();
    assert_eq!(*observed.lock().unwrap(), vec![false]);

    // Now parent (/system) watches child via non_cell_watching -> must report true.
    system.executor_for_test().watch(&guardian, &child);
    system.run_until_idle();
    child.tell("boom", child.clone());
    system.run_until_idle();
    assert_eq!(*observed.lock().unwrap(), vec![false, true]);
  }

  struct InlineResumeLeaf {
    instance: usize,
    log: Log,
  }

  impl InlineResumeLeaf {
    fn record(&self, event: &str) {
      self.log.lock().unwrap().push(format!("{event}({})", self.instance));
    }
  }

  impl Actor for InlineResumeLeaf {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      assert!(message != "fail", "inline child receive failed");
      self.record("answered");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.record("pre_restart");
      self.post_stop_with_context(context)?;
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.record("post_restart");
      assert!(self.instance != 2, "inline child post_restart failed");
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.record("post_stop");
      Ok(())
    }
  }

  #[test]
  fn issue301_inline_resume_restarts_a_fatal_child_for_its_own_failure() {
    use crate::kernel::actor::logging::{Error, LogEvent};

    let mut system = with_catcher("FatalChildInlineResume");
    let log = new_log();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&errors);
    let listener = system.function_ref("errors", move |_: Option<&ActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<Error>() {
        observed.lock().unwrap().push((error.cause_name().map(String::from), error.message().map(String::from)));
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    let decisions = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&decisions);
    let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |child, _| {
      let first = {
        let mut decisions = observed.lock().unwrap();
        let first = decisions.is_empty();
        decisions.push(child.clone());
        first
      };
      if first {
        Directive::Restart
      } else {
        panic!("inline decider panicked");
      }
    });
    let guardian = system_guardian_deciding_with(system.executor_for_test(), strategy);
    let instances = AtomicUsize::new(0);
    let recorded = Arc::clone(&log);
    let child = system.downgrade().spawn_child(
      &guardian,
      Props::new(move || InlineResumeLeaf {
        instance: instances.fetch_add(1, Ordering::SeqCst) + 1,
        log: Arc::clone(&recorded),
      }),
      Some("child"),
      SupervisorStrategy::default_strategy(),
    );
    child.tell("ping", child.clone());
    system.run_until_idle();
    assert_eq!(entries(&log), ["answered(1)"]);

    child.tell("fail", child.clone());
    child.tell("ping", child.clone());
    system.run_until_idle();
    assert_eq!(
      *decisions.lock().unwrap(),
      [child.clone(), child.clone()],
      "the inline decider must see the restart failure before it can panic and issue Resume"
    );
    // The child takes the caused Resume in its own run, so it never waits in
    // its queue; `SupervisionSends::resume_failed` decides it
    // (supervision_sends_test.rs). A fatal cell restarts only for a Resume
    // with a cause, which `post_restart(3)` below shows.
    let errors = errors.lock().unwrap();
    assert!(!errors.iter().any(|(cause, message)| cause.as_deref() == Some("PostRestartException")
      && message.as_deref() == Some("inline child post_restart failed")));
    assert!(errors.iter().any(|(cause, message)| cause.as_deref() == Some(core::any::type_name::<&str>())
      && message.as_deref() == Some("inline decider panicked")));
    assert!(!system.is_actor_terminated(&child));
    assert_eq!(
      entries(&log),
      ["answered(1)", "pre_restart(1)", "post_stop(1)", "post_restart(2)", "post_restart(3)", "answered(3)",]
    );
  }

  #[test]
  fn issue301_inline_resume_preserves_nonfatal_and_missing_instance_paths() {
    let mut system = with_catcher("InlineResumeWithoutInstance");
    let log = new_log();
    let recorded = Arc::clone(&log);
    let attempts = AtomicUsize::new(0);
    let asked = Arc::new(AtomicUsize::new(0));
    let guardian = system_guardian_deciding_with(system.executor_for_test(), panicking_decider(&asked));
    let child = system.downgrade().spawn_child(
      &guardian,
      Props::new(move || {
        assert!(attempts.fetch_add(1, Ordering::SeqCst) != 0, "child construction failed before creating an instance");
        Node::new("retried", &recorded)
      }),
      Some("child"),
      SupervisorStrategy::default_strategy(),
    );

    arm_observation(system.executor_for_test());
    observed_run_until_idle(&mut system);
    let messages = take_observation(system.executor_for_test()).unwrap();
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    assert!(!messages
      .iter()
      .any(|(target, message)| target == &child && matches!(message, SystemMessage::Resume { .. })));
    assert!(!system.is_actor_terminated(&child));

    let live =
      spawn(&system, &guardian, &Node::new("live", &log).failing_on("boom"), SupervisorStrategy::default_strategy());
    system.run_until_idle();
    live.tell("boom", live.clone());
    live.tell("ping", live.clone());
    system.run_until_idle();
    assert_eq!(asked.load(Ordering::SeqCst), 2);
    // `live` takes its caused Resume in the run that failed, so the Resume
    // never waits in its queue; `SupervisionSends::resume_failed` decides
    // it (supervision_sends_test.rs), and the ping it lets through shows it
    // arrived.
    assert_eq!(entries(&log), ["live:pre_start", "live:ping"], "nonfatal Resume must keep the same instance");
    let resume = SystemMessage::Resume {
      cause: Some(super::RestartCause {
        cause_name: "InlineResume",
        cause_type: "&str",
        message: "boom".into(),
        cause_payload: None,
        actor_path: None,
      }),
    };

    // A received Resume still retries Create, even though the failed-start
    // cell's own inline decider did not send one.
    system.executor_for_test().send_system(&child, resume);
    child.tell("ping", child.clone());
    system.run_until_idle();
    assert_eq!(entries(&log), ["live:pre_start", "live:ping", "retried:pre_start", "retried:ping"]);
  }

  #[test]
  fn a_resume_after_a_failure_carries_the_cause_to_the_perpetrator_child_only() {
    // Design 11.13.7, the `Resume` row, and 11.13.18 item 9.5: Pekko v2.0.0's
    // `faultResume` resumes its children with the cause of its own failure
    // only for the child that failure names as the perpetrator, and without
    // a cause for every other child (`dungeon/FaultHandling.scala:146-151`,
    // `dungeon/Children.scala:216-222`,
    // `child.resume(if (perp == child) causedByFailure else null)`).
    // `k`'s decider panics on `x`'s failure, so `k` fails with `x` as the
    // perpetrator; `k`'s parent is the `/system` guardian, whose decider
    // panics too, so `k` is resumed with the cause (11.13.7: the one
    // place a `Resume` is sent). The runs are taken one at a time, and the
    // `Resume`s `k` sends are read from its children's mailboxes before
    // either child runs: `x` is given the cause, `y` is not.
    let executor = super::catching_executor("Stage4bResumeCause");
    let log = new_log();
    let asked_for_k = Arc::new(AtomicUsize::new(0));
    let asked_for_x = Arc::new(AtomicUsize::new(0));
    let guardian = system_guardian_deciding_with(&executor, panicking_decider(&asked_for_k));
    let k = executor.spawn_child(
      &guardian,
      Node::new("k", &log).supervising_with(panicking_decider(&asked_for_x)).props(),
      Some("k"),
      SupervisorStrategy::default_strategy(),
    );
    executor.run_until_idle();
    let x = executor.spawn_named_child(&k, Node::new("x", &log).failing_on("boom").props(), "x").expect("`x`");
    let y = executor.spawn_named_child(&k, Node::new("y", &log).props(), "y").expect("`y`");
    executor.run_until_idle();

    x.tell("boom", x.clone());
    let mut runs = 0;
    while asked_for_k.load(Ordering::SeqCst) == 0
      || executor.mailbox_of(&k).is_some_and(|mailbox| mailbox.suspend_count() > 0)
    {
      let task = ManualExecutor::pop(&executor.manual).expect("a run is left before `k` is resumed");
      run_popped_task(&executor, task);
      runs += 1;
      assert!(runs <= 2, "`k` was not resumed in the runs of `x` and `k`");
    }
    assert_eq!(asked_for_x.load(Ordering::SeqCst), 1, "`k`'s decider was not asked once for `x`");
    assert_eq!(asked_for_k.load(Ordering::SeqCst), 1, "the guardian's decider was not asked once for `k`");

    let resumes_of = |executor: &super::Executor, child: &ActorRef| -> Vec<Option<super::RestartCause>> {
      let mailbox = executor.mailbox_of(child).expect("the child is in the table");
      mailbox
        .close()
        .system
        .into_iter()
        .filter_map(|message| match message {
          | super::SystemMessage::Resume { cause } => Some(cause),
          | _ => None,
        })
        .collect()
    };
    let causes = resumes_of(&executor, &x);
    let [Some(cause)] = causes.as_slice() else { panic!("the perpetrator `x` needs one caused Resume: {causes:?}") };
    assert_eq!(cause.cause_name, core::any::type_name::<&str>());
    assert_eq!(cause.message, "the decider fails");
    let causes = resumes_of(&executor, &y);
    assert!(matches!(causes.as_slice(), [None]), "`y` must receive one causeless Resume: {causes:?}");
  }

  #[test]
  fn issue301_resume_forwards_the_parent_failure_payload_to_only_the_child_that_caused_it() {
    let mut system = with_catcher("ForwardResumeFailurePayload");
    let log = new_log();
    let ancestor_decider = SupervisorStrategy::one_for_one(3).with_decider(|_, _| panic!("outer decider panic"));
    let guardian = system_guardian_deciding_with(system.executor_for_test(), ancestor_decider);
    let parent_decider = SupervisorStrategy::one_for_one(3).with_decider(|_, _| panic!("direct parent's own failure"));
    let k = spawn(
      &system,
      &guardian,
      &Node::new("k", &log).supervising_with(parent_decider),
      SupervisorStrategy::default_strategy(),
    );
    system.run_until_idle();
    let (x, y) = {
      let executor = system.executor_for_test();
      let x = executor.spawn_named_child(&k, Node::new("x", &log).failing_on("boom").props(), "x").unwrap();
      let y = executor.spawn_named_child(&k, Node::new("y", &log).props(), "y").unwrap();
      (x, y)
    };
    system.run_until_idle();

    arm_observation(system.executor_for_test());
    x.tell("boom", x.clone());
    x.tell("ping", x.clone());
    y.tell("ping", y.clone());
    observed_run_until_idle(&mut system);
    let trace = take_observation(system.executor_for_test()).unwrap();
    let resumes_for = |child: &ActorRef| -> Vec<&Option<super::RestartCause>> {
      trace
        .iter()
        .filter_map(|(target, message)| match message {
          | SystemMessage::Resume { cause } if target == child => Some(cause),
          | _ => None,
        })
        .collect()
    };
    let for_x = resumes_for(&x);
    let for_y = resumes_for(&y);
    let [Some(with_cause)] = for_x.as_slice() else {
      panic!("the failing child must get one caused Resume: {for_x:?}")
    };
    assert!(matches!(for_y.as_slice(), [None]), "the sibling must get one causeless Resume: {for_y:?}");
    let recorded = entries(&log);
    for expected in ["k:pre_start", "x:pre_start", "y:pre_start", "x:ping", "y:ping"] {
      assert!(recorded.iter().any(|event| event == expected), "{recorded:?}");
    }
    assert_eq!(recorded.len(), 5, "Resume must keep the nonfatal instances: {recorded:?}");
    assert_eq!(with_cause.cause_name, core::any::type_name::<&str>());
    assert_eq!(with_cause.message, "direct parent's own failure");
  }

  struct CascadingRestartFailures {
    number: usize,
  }

  impl Actor for CascadingRestartFailures {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message == "first failure" {
        std_panic::panic_any(String::from("initial receive failure"));
      }
      assert!(message != "later failure", "ordinary failure after successful retry");
      context.sender().tell(self.number, context.self_ref());
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      match self.number {
        | 2 => panic!("instance 2 hook failure"),
        | 3 => std_panic::panic_any(String::from("instance 3 hook failure")),
        | _ => {},
      };
      Ok(())
    }
  }

  /// A supervision `Error` event captured as `(cause_name, cause_message, message)`.
  type RecordedError = (Option<String>, Option<String>, Option<String>);

  struct CascadingRun {
    system: ActorSystem,
    child: ActorRef,
    parent: ActorRef,
    trace: Vec<(ActorRef, SystemMessage)>,
    errors: Arc<Mutex<Vec<RecordedError>>>,
  }

  fn child_after_two_failed_restarts() -> CascadingRun {
    use crate::kernel::actor::logging::{Error, LogEvent};

    let mut system = with_catcher("CascadingRestartFailures");
    let errors = Arc::new(Mutex::new(Vec::new()));
    let observed_errors = Arc::clone(&errors);
    let listener = system.function_ref("cascading-errors", move |_: Option<&ActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<Error>() {
        observed_errors.lock().unwrap().push((
          error.cause_name().map(String::from),
          error.cause_message().map(String::from),
          error.message().map(String::from),
        ));
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    let strategy = SupervisorStrategy::one_for_one(5).with_decider(|_, _| Directive::Restart);
    let parent = system.actor_of(Node::new("parent", &new_log()).supervising_with(strategy).props());
    system.run_until_idle();
    let instances = AtomicUsize::new(0);
    let child = system
      .executor_for_test()
      .spawn_named_child(
        &parent,
        Props::new(move || CascadingRestartFailures { number: instances.fetch_add(1, Ordering::SeqCst) + 1 }),
        "child",
      )
      .unwrap();
    let replies = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&replies);
    let probe = system.function_ref("probe", move |sender: Option<&ActorRef>, message: Message| {
      if let Some(number) = message.downcast_ref::<usize>() {
        observed.lock().unwrap().push((sender.cloned().expect("the child replies with itself as the sender"), *number));
      }
    });
    system.run_until_idle();
    child.tell("ping", probe.clone());
    system.run_until_idle();
    arm_observation(system.executor_for_test());
    child.tell("first failure", probe.clone());
    assert!(observed_run_one(&mut system), "the initial receive failure ran");
    {
      let executor = system.executor_for_test();
      let mailbox = executor.mailbox_of(&child).unwrap();
      assert_eq!(mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(), Some(child.clone()));
      assert!(!mailbox.with_cell(|cell| cell.is_failed_fatally()).unwrap());
    }
    child.tell("ping", probe);
    observed_run_until_idle(&mut system);
    let trace = take_observation(system.executor_for_test()).unwrap();
    assert_eq!(*replies.lock().unwrap(), [(child.clone(), 1), (child.clone(), 4)]);
    CascadingRun { system, child, parent, trace, errors }
  }

  #[test]
  fn issue301_consecutive_failed_restarts_keep_each_current_and_original_cause() {
    let CascadingRun { child, parent, trace, .. } = child_after_two_failed_restarts();
    let failures: Vec<_> = trace
      .iter()
      .filter_map(|(target, message)| match message {
        | SystemMessage::Failed(failure) if target == &parent && failure.child == child => {
          Some((failure.cause_name, failure.cause_type, failure.message.as_deref().unwrap_or_default()))
        },
        | _ => None,
      })
      .collect();
    let [first, after_first_restart, after_second_restart] = failures.as_slice() else {
      panic!("expected exactly three notifications for the same child: {failures:?}");
    };
    let causes: Vec<_> = trace
      .iter()
      .filter_map(|(target, message)| match message {
        | SystemMessage::Recreate { cause } if target == &child => Some(cause),
        | _ => None,
      })
      .collect();
    let [initial, middle, last] = causes.as_slice() else { panic!("expected three restart causes: {causes:?}") };
    assert_eq!(initial.message, "initial receive failure");
    assert_eq!(middle.message, "instance 2 hook failure");
    assert_eq!(last.message, "instance 3 hook failure");
    let last_cause = format!("{last:?}");
    let prior = last_cause.find("instance 2 hook failure");
    let original = last_cause.find("initial receive failure");
    assert_eq!(
      (*first, *after_first_restart, *after_second_restart, prior.is_some() && prior < original),
      (
        (core::any::type_name::<String>(), core::any::type_name::<String>(), "initial receive failure"),
        ("PostRestartException", core::any::type_name::<&str>(), "instance 2 hook failure"),
        ("PostRestartException", core::any::type_name::<String>(), "instance 3 hook failure"),
        true,
      ),
      "each notice needs its own payload type, and the last RestartCause needs the middle and initial failures: {last_cause}"
    );
  }

  #[test]
  fn issue301_consecutive_failed_restarts_name_the_previous_wrapper_in_the_supervision_log() {
    let CascadingRun { errors, .. } = child_after_two_failed_restarts();
    let errors = errors.lock().unwrap();
    let post_restart: Vec<_> =
      errors.iter().filter(|(cause_name, _, _)| cause_name.as_deref() == Some("PostRestartException")).collect();
    assert_eq!(post_restart.len(), 2, "{errors:?}");
    assert!(
      post_restart[0].1.as_deref().unwrap().contains("class alloc::string::String"),
      "the first failed restart must name the initial payload type: {:?}",
      post_restart[0]
    );
    assert!(
      post_restart[1].1.as_deref().unwrap().contains("class PostRestartException"),
      "the second failed restart must name the previous PostRestartException wrapper: {:?}",
      post_restart[1]
    );
  }

  #[test]
  fn issue301_fatal_cells_do_not_record_a_later_ordinary_failure_reference() {
    let CascadingRun { mut system, child, parent, .. } = child_after_two_failed_restarts();
    arm_observation(system.executor_for_test());
    child.tell("later failure", child.clone());
    assert!(observed_run_one(&mut system), "the ordinary receive failure ran");
    let trace = take_observation(system.executor_for_test()).unwrap();
    let executor = system.executor_for_test();
    let mailbox = executor.mailbox_of(&child).expect("the parent has yet to decide");
    assert!(mailbox.with_cell(|cell| cell.is_failed_fatally()).unwrap());
    assert!(mailbox.is_suspended());
    assert_eq!(
      trace.iter().filter(|(target, message)| target == &parent && matches!(message,
        SystemMessage::Failed(failure) if failure.child == child && failure.message.as_deref() == Some("ordinary failure after successful retry")
      )).count(),
      1,
      "fatal state does not suppress the subsequent failure notice"
    );
    let perpetrator = mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap();
    assert!(perpetrator.is_none(), "fatal and the ordinary failure reference are exclusive: {perpetrator:?}");
  }

  fn run_one_task(system: &ActorSystem) -> bool {
    let executor = system.executor_for_test();
    let Some(task) = ManualExecutor::pop(&executor.manual) else {
      return false;
    };
    run_popped_task(executor, task);
    true
  }

  #[test]
  fn issue486_entering_termination_wait_records_self_as_perpetrator_and_finishes_on_child_end() {
    let mut system = with_catcher("Issue486EnteringTerminationWait");
    let log = new_log();
    let parent = system.actor_of(Node::new("parent", &log).props());
    let child = spawn(&system, &parent, &Node::new("child", &log), SupervisorStrategy::default_strategy());
    let _grandchild = spawn(&system, &child, &Node::new("grandchild", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    system.stop(&parent);
    assert!(system.run_one(), "the user guardian forwards StopChild as Terminate");
    assert!(run_one_task(&system), "parent runs its first Terminate");
    let parent_mailbox = {
      let executor = system.executor_for_test();
      let mailbox = executor.mailbox_of(&parent).expect("parent is waiting for its child");
      assert!(executor.is_terminating(&parent));
      assert_eq!(mailbox.suspend_count(), 1);
      assert_eq!(mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(), Some(parent.clone()));
      assert!(!mailbox.with_cell(|cell| cell.is_failed_fatally()).unwrap());
      mailbox
    };

    // A duplicate Terminate while already waiting must neither suspend again
    // nor clear or alter the recorded self perpetrator.
    assert!(super::Mailbox::system_send(&parent_mailbox, SystemMessage::Terminate).is_ok());
    assert!(run_one_task(&system), "child enters termination wait for grandchild");
    assert!(run_one_task(&system), "parent handles duplicate Terminate while still waiting");
    {
      let executor = system.executor_for_test();
      assert!(executor.is_terminating(&parent));
      assert_eq!(parent_mailbox.suspend_count(), 1);
      assert_eq!(parent_mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(), Some(parent.clone()));
    }

    system.run_until_idle();
    assert!(system.is_actor_terminated(&parent));
    assert!(parent_mailbox.is_closed());
  }

  #[test]
  fn issue486_entering_termination_wait_overwrites_prior_child_perpetrator_for_resume() {
    let mut system = with_catcher("Issue486OverwritesPriorFailedRef");
    let log = new_log();
    let asked = Arc::new(AtomicUsize::new(0));
    let stop_all = SupervisorStrategy::one_for_one(5).with_decider(|_, _| Directive::Stop);
    let grandparent = system.actor_of(Node::new("grandparent", &log).supervising_with(stop_all.clone()).props());
    let parent =
      spawn(&system, &grandparent, &Node::new("parent", &log).supervising_with(panicking_decider(&asked)), stop_all);
    let c1 = spawn(&system, &parent, &Node::new("c1", &log).failing_on("boom"), panicking_decider(&asked));
    let _gc1 = spawn(&system, &c1, &Node::new("gc1", &log), SupervisorStrategy::default_strategy());
    let _c2 = spawn(&system, &parent, &Node::new("c2", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    c1.tell("boom", c1.clone());
    for _ in 0..8 {
      let recorded = system
        .executor_for_test()
        .mailbox_of(&parent)
        .and_then(|mailbox| mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap());
      if recorded.as_ref() == Some(&c1) {
        break;
      }
      assert!(run_one_task(&system), "expected parent decider panic to record c1 as perpetrator");
    }
    let parent_mailbox = {
      let executor = system.executor_for_test();
      let mailbox = executor.mailbox_of(&parent).expect("parent is still live");
      assert!(!executor.is_terminating(&parent));
      assert_eq!(mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(), Some(c1.clone()));
      assert!(!mailbox.with_cell(|cell| cell.is_failed_fatally()).unwrap());
      mailbox
    };

    // Drive until grandparent's Stop directive delivers Terminate to parent.
    for _ in 0..16 {
      let is_terminating = system.executor_for_test().is_terminating(&parent);
      if is_terminating {
        break;
      }
      assert!(run_one_task(&system), "expected parent to enter termination wait");
    }
    {
      let executor = system.executor_for_test();
      assert!(executor.is_terminating(&parent));
      assert_eq!(
        parent_mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(),
        Some(parent.clone()),
        "entering termination wait must overwrite prior FailedRef(c1) with FailedRef(parent)"
      );
    }

    // Directly exercise fault_resume with a cause while parent waits for its
    // children: because setFailed(self) overwrote FailedRef(c1), c1 must not
    // receive the cause, and parent's perpetrator is cleared.
    let synthetic_cause = super::RestartCause {
      cause_name: "RuntimeException",
      cause_type: "RuntimeException",
      message: String::from("synthetic resume during termination").into(),
      cause_payload: None,
      actor_path: None,
    };
    assert!(
      super::Mailbox::system_send(&parent_mailbox, SystemMessage::Resume { cause: Some(synthetic_cause) }).is_ok()
    );
    assert!(super::Mailbox::system_send(&parent_mailbox, SystemMessage::Terminate).is_ok());
    let mut parent_resumed = false;
    let mut trace = Vec::new();
    for _ in 0..16 {
      let executor = system.executor_for_test();
      let Some(task) = ManualExecutor::pop(&executor.manual) else {
        break;
      };
      let is_parent_turn = matches!(&*task.0, super::ManualTask::Run(run) if run.is_for(&parent_mailbox));
      if is_parent_turn {
        arm_observation(executor);
      }
      observed_run_task(executor, task);
      if is_parent_turn {
        trace = take_observation(executor).unwrap();
        parent_resumed = true;
        break;
      }
    }
    assert!(parent_resumed, "parent must process the queued Resume while waiting");
    let c1_resumes: Vec<_> = trace
      .iter()
      .filter_map(|(target, message)| match message {
        | SystemMessage::Resume { cause } if target == &c1 => Some(cause.as_ref()),
        | _ => None,
      })
      .collect();
    assert!(
      matches!(c1_resumes.as_slice(), [None]),
      "c1 must receive a causeless Resume because parent overwrote FailedRef(c1): {c1_resumes:?}"
    );
    assert!(system.executor_for_test().is_terminating(&parent));
    assert_eq!(
      parent_mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(),
      None,
      "a repeated Terminate must leave the failure reference cleared by Resume"
    );

    system.run_until_idle();
    assert!(system.is_actor_terminated(&parent));
  }

  struct FatalPostRestartParent {
    number: usize,
  }

  impl Actor for FatalPostRestartParent {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      assert!(message != "boom", "initial failure");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      _context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      // Keep children alive across the restart so Terminate enters termination wait.
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      assert!(self.number != 2, "fatal post_restart failure");
      Ok(())
    }
  }

  #[test]
  fn issue486_entering_termination_wait_preserves_failed_fatally() {
    let mut system = with_catcher("Issue486PreservesFailedFatally");
    let log = new_log();
    let failures = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&failures);
    let strategy = SupervisorStrategy::one_for_one(5).with_decider(move |_, _| {
      if seen.fetch_add(1, Ordering::SeqCst) == 0 {
        Directive::Restart
      } else {
        Directive::Stop
      }
    });
    let grandparent = system.actor_of(Node::new("grandparent", &log).supervising_with(strategy).props());
    system.run_until_idle();
    let instances = Arc::new(AtomicUsize::new(0));
    let parent = system
      .executor_for_test()
      .spawn_named_child(
        &grandparent,
        Props::new({
          let instances = Arc::clone(&instances);
          move || FatalPostRestartParent { number: instances.fetch_add(1, Ordering::SeqCst) + 1 }
        }),
        "parent",
      )
      .unwrap();
    let _child = spawn(&system, &parent, &Node::new("child", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    parent.tell("boom", parent.clone());
    for _ in 0..24 {
      let is_terminating = system.executor_for_test().is_terminating(&parent);
      if is_terminating {
        break;
      }
      assert!(run_one_task(&system), "expected fatally failed parent to enter termination wait");
    }
    {
      let executor = system.executor_for_test();
      let mailbox = executor.mailbox_of(&parent).expect("parent is waiting for child");
      assert!(executor.is_terminating(&parent));
      assert!(mailbox.with_cell(|cell| cell.is_failed_fatally()).unwrap());
      assert_eq!(
        mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(),
        None,
        "entering termination wait must preserve FailedFatally without setting FailedRef"
      );
    }

    system.run_until_idle();
    assert!(system.is_actor_terminated(&parent));
  }

  #[test]
  fn issue486_failure_while_terminating_suspends_failing_child_and_keeps_self_perpetrator() {
    let mut system = with_catcher("Issue486FailureWhileTerminating");
    let log = new_log();
    let asked = Arc::new(AtomicUsize::new(0));
    let stop_all = SupervisorStrategy::one_for_one(5).with_decider(|_, _| Directive::Stop);
    let grandparent = system.actor_of(Node::new("grandparent", &log).supervising_with(stop_all).props());
    let parent = spawn(
      &system,
      &grandparent,
      &Node::new("parent", &log).supervising_with(panicking_decider(&asked)),
      SupervisorStrategy::one_for_one(5).with_decider(|_, _| Directive::Stop),
    );
    let c1 = spawn(&system, &parent, &Node::new("c1", &log), panicking_decider(&asked));
    let _gc1 = spawn(&system, &c1, &Node::new("gc1", &log), SupervisorStrategy::default_strategy());
    let _c2 = spawn(&system, &parent, &Node::new("c2", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    system.stop(&parent);
    assert!(run_one_task(&system), "parent enters termination wait");
    let parent_mailbox = {
      let executor = system.executor_for_test();
      assert!(executor.is_terminating(&parent));
      executor.mailbox_of(&parent).expect("parent is waiting for children")
    };

    let child_failure = super::Failure {
      child: c1.clone(),
      original_actor: None,
      kind: super::FailureKind::MessageHandling,
      cause_name: "RuntimeException",
      message: Some(String::from("child failed during parent shutdown")),
      cause_type: "RuntimeException",
      cause_payload: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    // While suspended in termination wait, Failed(c1) is stashed; a causeless
    // Resume lifts the suspend without clearing perpetrator, letting parent
    // invoke handle_failed(c1) while still terminating.
    assert!(super::Mailbox::system_send(&parent_mailbox, SystemMessage::Failed(Box::new(child_failure))).is_ok());
    assert!(super::Mailbox::system_send(&parent_mailbox, SystemMessage::Resume { cause: None }).is_ok());

    let mut parent_failed_turn = Vec::new();
    let mut handled = false;
    for _ in 0..16 {
      let executor = system.executor_for_test();
      let Some(task) = ManualExecutor::pop(&executor.manual) else {
        break;
      };
      let is_parent_turn = matches!(&*task.0, super::ManualTask::Run(run) if run.is_for(&parent_mailbox));
      if is_parent_turn {
        arm_observation(executor);
      }
      observed_run_task(executor, task);
      if is_parent_turn {
        parent_failed_turn = take_observation(executor).unwrap();
        handled = true;
        break;
      }
    }
    assert!(handled, "parent must handle Failed(c1) while waiting for children");
    assert_eq!(asked.load(Ordering::SeqCst), 1, "parent decider must run for c1");
    assert_eq!(
      parent_mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(),
      Some(parent.clone()),
      "perpetrator must remain parent rather than switching to c1"
    );
    assert!(
      parent_failed_turn.iter().any(|(target, message)| target == &c1 && matches!(message, SystemMessage::Suspend)),
      "c1 must also receive Suspend because parent was already marked failed on termination wait: {parent_failed_turn:?}"
    );
    let escalated: Vec<bool> = parent_failed_turn
      .iter()
      .filter_map(|(target, message)| match message {
        | SystemMessage::Failed(failure) if target == &grandparent && failure.child == parent => {
          Some(failure.escalation)
        },
        | _ => None,
      })
      .collect();
    assert_eq!(
      escalated,
      [false],
      "parent failure during shutdown must not be flagged as escalation: {parent_failed_turn:?}"
    );

    system.run_until_idle();
    assert!(system.is_actor_terminated(&parent));
  }

  #[test]
  fn issue482_stale_failed_records_old_child_as_perpetrator() {
    let mut system = with_catcher("Issue482ExecutorChecks");
    let log = new_log();
    let guardian = system.actor_of(Node::new("g", &log).props());
    let marker = system.actor_of(Node::new("marker", &log).props());
    let marker_for_hook = marker;
    let hook_parent = spawn(
      &system,
      &guardian,
      &Node::new("p", &log).supervising_with(SupervisorStrategy::one_for_one(3).with_child_terminated(
        move |context, _child, _siblings| {
          marker_for_hook.tell("tick", context.self_ref());
          panic!("simulated hook failure");
        },
      )),
      SupervisorStrategy::default_strategy(),
    );
    let c1 =
      spawn(&system, &hook_parent, &Node::new("c1", &log).failing_on("boom"), SupervisorStrategy::default_strategy());
    let c2 = spawn(&system, &hook_parent, &Node::new("c2", &log), SupervisorStrategy::default_strategy());
    let c3 = spawn(&system, &hook_parent, &Node::new("c3", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();

    // `c1` fails and is restarted by `p`, retaining `Failed(c1)` while `p` is not failed.
    c1.tell("boom", guardian);
    system.run_until_idle();

    // Stopping `c2` triggers `p`'s hook (which queues `"tick"` to `marker` and panics).
    // `run_one()` stops when `marker` handles `"tick"`, right after `p`'s `handle_invoke_failure`
    // and before `guardian` processes `Failed(p)`.
    arm_observation(system.executor_for_test());
    system.stop(&c2);
    assert!(observed_run_one(&mut system), "marker did not stop run_one after hook failure");
    let hook_trace = take_observation(system.executor_for_test()).unwrap();
    {
      let executor = system.executor_for_test();
      let parent_mailbox = executor.mailbox_of(&hook_parent).expect("parent mailbox exists");
      let perpetrator = parent_mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap();
      assert_eq!(perpetrator, Some(c1.clone()), "stale Failed(c1) must be recorded as perpetrator");
      assert_eq!(
        hook_trace.iter().filter(|(target, msg)| target == &c1 && matches!(msg, SystemMessage::Suspend)).count(),
        0,
        "`c1` must be skipped from Suspend: {hook_trace:?}"
      );
      assert_eq!(
        hook_trace.iter().filter(|(target, msg)| target == &c3 && matches!(msg, SystemMessage::Suspend)).count(),
        1,
        "`c3` must be suspended: {hook_trace:?}"
      );
    }
  }

  #[test]
  fn issue482_fatal_decider_panic_skips_child_and_preserves_fatal_state() {
    // Fatal + `handle_failed` (DeciderPanicked): Pekko keeps `FailedFatally`
    // (`perpetrator == None`) while still skipping the failed child from `Suspend`.
    struct FatalOnceParent {
      number: usize,
      marker: ActorRef,
    }
    impl Actor for FatalOnceParent {
      fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
        assert!(message.downcast_ref::<&str>() != Some(&"boom"), "initial parent failure");
        Ok(())
      }

      fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
        assert!(self.number != 2, "post_restart failure marks fatal");
        Ok(())
      }

      fn supervisor_strategy(&self) -> SupervisorStrategy {
        let marker = self.marker.clone();
        SupervisorStrategy::one_for_one(3).with_decider(move |child, _| {
          marker.tell("tick", child.clone());
          panic!("simulated decider panic");
        })
      }
    }

    let mut fatal_system = with_catcher("Issue482FatalDeciderPanic");
    let fatal_log = new_log();
    let fatal_guardian = fatal_system.actor_of(
      Node::new("fg", &fatal_log)
        .supervising_with(SupervisorStrategy::one_for_one(5).with_decider(|_, _| Directive::Restart))
        .props(),
    );
    let fatal_marker = fatal_system.actor_of(Node::new("fmarker", &fatal_log).props());
    fatal_system.run_until_idle();
    let instances = AtomicUsize::new(0);
    let fatal_parent = fatal_system.executor_for_test().spawn_child(
      &fatal_guardian,
      Props::new(move || FatalOnceParent {
        number: instances.fetch_add(1, Ordering::SeqCst) + 1,
        marker: fatal_marker.clone(),
      }),
      Some("fp"),
      SupervisorStrategy::one_for_one(5),
    );
    fatal_system.run_until_idle();

    // Trigger initial failure -> instance 2 panics in `post_restart` (marks `failed_fatally`)
    // -> instance 3 succeeds, leaving `fatal_parent` alive with `is_failed_fatally == true` and `perpetrator == None`.
    fatal_parent.tell("boom", fatal_guardian.clone());
    fatal_system.run_until_idle();

    let fc1 = fatal_system
      .executor_for_test()
      .spawn_named_child(&fatal_parent, Node::new("fc1", &fatal_log).failing_on("boom").props(), "fc1")
      .expect("spawn fc1");
    let fc2 = fatal_system
      .executor_for_test()
      .spawn_named_child(&fatal_parent, Node::new("fc2", &fatal_log).props(), "fc2")
      .expect("spawn fc2");
    fatal_system.run_until_idle();

    {
      let executor = fatal_system.executor_for_test();
      let mailbox = executor.mailbox_of(&fatal_parent).expect("fatal parent mailbox exists");
      assert!(mailbox.with_cell(|cell| cell.is_failed_fatally()).unwrap(), "setup did not mark parent fatal");
      assert_eq!(mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(), None);
    }

    arm_observation(fatal_system.executor_for_test());
    fc1.tell("boom", fatal_guardian);
    assert!(observed_run_one(&mut fatal_system));
    assert!(observed_run_one(&mut fatal_system));
    let trace = take_observation(fatal_system.executor_for_test()).unwrap();
    {
      let executor = fatal_system.executor_for_test();
      let parent_mailbox = executor.mailbox_of(&fatal_parent).expect("fatal parent mailbox exists");
      assert!(parent_mailbox.with_cell(|cell| cell.is_failed_fatally()).unwrap());
      assert_eq!(parent_mailbox.with_cell(|cell| cell.perpetrator().cloned()).unwrap(), None);
      assert_eq!(
        trace.iter().filter(|(target, msg)| target == &fc1 && matches!(msg, SystemMessage::Suspend)).count(),
        0,
        "fatal parent decider panic must skip suspending the failed child `fc1`: {trace:?}"
      );
      assert_eq!(
        trace.iter().filter(|(target, msg)| target == &fc2 && matches!(msg, SystemMessage::Suspend)).count(),
        1,
        "fatal parent decider panic must still suspend sibling `fc2`: {trace:?}"
      );
    }
  }

  #[test]
  fn a_held_failure_of_a_child_that_has_left_the_table_is_dropped() {
    let mut system = with_catcher("Stage4aDroppedDecision");
    let log = new_log();
    let dead = dead_letters_of(&mut system);
    let asked = Arc::new(AtomicUsize::new(0));
    let slow = Arc::new(Mutex::new(None::<ActorRef>));
    let to_stop = Arc::clone(&slow);
    let grandparent_node = Node::new("g", &log).failing_on("boom").on_pre_restart(move |context| {
      if let Some(child) = to_stop.lock().unwrap().clone() {
        context.stop(&child);
      }
    });
    let grandparent = system.actor_of(grandparent_node.props());
    let x = spawn(&system, &grandparent, &Node::new("x", &log), SupervisorStrategy::default_strategy());
    *slow.lock().unwrap() = Some(x);
    // Both the strategy `p` applies to its children and the one `c` is
    // started with count the decisions asked of them, so `asked` reads every
    // decider that could answer for `c`.
    let parent = spawn(
      &system,
      &grandparent,
      &Node::new("p", &log).supervising_with(panicking_decider(&asked)),
      SupervisorStrategy::one_for_one(5),
    );
    let child = spawn(&system, &parent, &Node::new("c", &log).failing_on("boom"), panicking_decider(&asked));
    system.run_until_idle();

    // `g` fails and suspends `p`, and `c` takes its own `boom` before
    // `p`'s `Suspend` reaches it, so `c` fails and its `Failed` is held by
    // the suspended `p`. `g` waits for `x` in its restart; once `g` has
    // restarted, `p`, a survivor of `g`'s restart, is recreated once
    // (design 11.13.6, D4b-1 A), and its default `pre_restart` stops `c`,
    // which leaves `p`'s table. The held `Failed(c)` is then dropped, as
    // Pekko v2.0.0 drops a `Failed` from an unknown child
    // (`dungeon/FaultHandling.scala:307-324`): the decider is never asked
    // (design 11.13.13, decision 1, and 11.13.18 item 6). That `c` failed
    // at all is read from dead letters: its `boom` was taken, not left.
    grandparent.tell("boom", grandparent.clone());
    child.tell("boom", child.clone());
    system.run_until_idle();

    assert_eq!(entries(&dead), Vec::<String>::new(), "`c` did not take its `boom`, so it never failed");
    assert_eq!(asked.load(Ordering::SeqCst), 0, "the decider was asked about a child that had left the table");
    let log = entries(&log);
    assert_eq!(log.iter().filter(|entry| *entry == "p:post_restart").count(), 1, "{log:?}");
    assert!(!system.is_actor_terminated(&parent));
    assert!(system.is_actor_terminated(&child));
  }

  // ----- a restart waits only for the children its parent stopped (#347)
  //
  // Pekko marks a child to wait for only in `Children.stop`, and only when
  // the caller's own table holds the child (`dungeon/Children.scala:132-145`).
  // A restart that keeps its children waits for the marked ones alone
  // (`dungeon/FaultHandling.scala:114`). Design of #234, section 11.13.23.
  //
  // Every case has `g`, a top-level actor that `/user` restarts on `boom`,
  // whose restart keeps its children; its children `x` (with a child `y`)
  // and `s`. A case stops `x` (or makes it fail), tells `g` its `boom` with
  // no `run_until_idle` in between, and runs once.

  // The actor the `stop-target` message stops, filled in once it is spawned.
  type Target = Arc<Mutex<Option<ActorRef>>>;

  // The errors the respawn of a `post_restart` was refused with.
  type Refusals = Arc<Mutex<Vec<ActorCreationError>>>;

  // One of `g`, `x`, `s` and `y`. Records its hooks as `label:hook`. Its
  // `pre_restart` keeps the children unless `stops_children_on_restart`, and
  // its `post_restart` never runs `pre_start`.
  #[derive(Clone)]
  struct Member {
    label: &'static str,
    log: Log,
    fail_on: Option<&'static str>,
    target: Target,
    child: Option<(Props, &'static str)>,
    respawn: Option<(Props, &'static str)>,
    refusals: Refusals,
    stops_children_on_restart: bool,
    strategy: Option<SupervisorStrategy>,
  }

  impl Member {
    fn new(label: &'static str, log: &Log, target: &Target) -> Self {
      Self {
        label,
        log: Arc::clone(log),
        fail_on: None,
        target: Arc::clone(target),
        child: None,
        respawn: None,
        refusals: Arc::new(Mutex::new(Vec::new())),
        stops_children_on_restart: false,
        strategy: None,
      }
    }

    fn props(&self) -> Props {
      let member = self.clone();
      Props::new(move || member.clone())
    }

    fn record(&self, what: &str) {
      self.log.lock().unwrap().push(format!("{}:{what}", self.label));
    }
  }

  impl Actor for Member {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.record("pre_start");
      if let Some((props, name)) = self.child.clone() {
        context.actor_of(props, name).expect("the name is free");
      };
      Ok(())
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      self.strategy.clone().unwrap_or_else(SupervisorStrategy::default_strategy)
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let Some(text) = message.downcast_ref::<&'static str>() else {
        return Ok(());
      };
      assert!(Some(*text) != self.fail_on, "{} fails on {text}", self.label);
      match *text {
        | "stop-target" => {
          let target = self.target.lock().unwrap().clone().expect("the target is spawned");
          context.stop(&target);
        },
        | "stop-self" => {
          let me = context.self_ref();
          context.stop(&me);
        },
        | "reply-stop" => {
          let reply_to = context.dead_letters();
          context.stop_and_reply_after_termination(reply_to, "bye");
        },
        | _ => {},
      };
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.record("post_stop");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.record("pre_restart");
      if self.stops_children_on_restart {
        context.stop_children();
        self.post_stop_with_context(context)?;
      };
      Ok(())
    }

    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.record("post_restart");
      if let Some((props, name)) = self.respawn.clone() {
        let outcome = match context.actor_of(props, name) {
          | Ok(_) => "ok",
          | Err(refusal) => {
            self.refusals.lock().unwrap().push(refusal);
            "refused"
          },
        };
        self.record(&format!("respawn {name} {outcome}"));
      };
      Ok(())
    }
  }

  struct Family {
    system: ActorSystem,
    log: Log,
    g: ActorRef,
    x: ActorRef,
    s: ActorRef,
    refusals: Refusals,
  }

  // Starts `g`, `x`, `y` and `s`, runs until idle, and clears the log.
  // `g_strategy` is the strategy `g` applies to its children, `x_strategy`
  // the one `x` is spawned with, and `respawns_x` makes `g`'s `post_restart`
  // try to start a child named `x` again.
  fn family(
    name: &str,
    g_strategy: Option<SupervisorStrategy>,
    x_strategy: SupervisorStrategy,
    respawns_x: bool,
  ) -> Family {
    let mut system = with_catcher(name);
    let log = new_log();
    let target: Target = Arc::new(Mutex::new(None));
    let y = Member::new("y", &log, &target);
    let x = Member { fail_on: Some("boom-x"), child: Some((y.props(), "y")), ..Member::new("x", &log, &target) };
    let s = Member { stops_children_on_restart: true, ..Member::new("s", &log, &target) };
    let refusals: Refusals = Arc::new(Mutex::new(Vec::new()));
    let g = Member {
      fail_on: Some("boom"),
      respawn: respawns_x.then(|| (x.props(), "x")),
      refusals: Arc::clone(&refusals),
      strategy: g_strategy,
      ..Member::new("g", &log, &target)
    };
    let g = system.actor_of(g.props());
    let x = system.downgrade().spawn_child(&g, x.props(), Some("x"), x_strategy);
    *target.lock().unwrap() = Some(x.clone());
    let s = system.downgrade().spawn_child(&g, s.props(), Some("s"), SupervisorStrategy::default_strategy());
    system.run_until_idle();
    log.lock().unwrap().clear();
    Family { system, log, g, x, s, refusals }
  }

  fn count(log: &[String], entry: &str) -> usize {
    log.iter().filter(|held| *held == entry).count()
  }

  // The premise of every case: `g` began its restart while `x` was still in
  // its table. Were `x` gone first, a case would pass whether or not `g`'s
  // table marked it. It leans on the order the hand-run dispatcher gives,
  // not on Pekko.
  fn assert_x_was_in_the_table_when_g_restarted(log: &[String]) {
    assert!(
      position(log, "g:pre_restart") < position(log, "y:post_stop"),
      "`x` had gone before `g` began its restart: {log:?}"
    );
  }

  // `g` ran its `post_restart` right after its `pre_restart`, with no wait
  // for `x`, and `x` stopped once, after `y`, without a restart of its own.
  // Pekko fixes only that the two hooks of `g` run back to back
  // (`faultRecreate` goes on to `finishRecreate` at once); where the stops
  // of `y` and `x` fall around them is the hand-run dispatcher's.
  fn assert_g_did_not_wait_for_x(family: &Family, log: &[String]) {
    assert_x_was_in_the_table_when_g_restarted(log);
    assert_eq!(count(log, "g:pre_restart"), 1, "{log:?}");
    assert_eq!(count(log, "g:post_restart"), 1, "{log:?}");
    assert_eq!(
      log.get(position(log, "g:pre_restart") + 1).map(String::as_str),
      Some("g:post_restart"),
      "`g` waited for a child it did not stop: {log:?}"
    );
    assert_eq!(count(log, "y:post_stop"), 1, "{log:?}");
    assert_eq!(count(log, "x:post_stop"), 1, "{log:?}");
    assert!(position(log, "y:post_stop") < position(log, "x:post_stop"), "{log:?}");
    assert_eq!(count(log, "x:pre_restart"), 0, "`x` restarted: {log:?}");
    assert_eq!(count(log, "x:post_restart"), 0, "`x` restarted: {log:?}");
    assert!(family.system.is_actor_terminated(&family.x));
  }

  // `g` waited for `x`, which it stopped itself: of the lines of `g`, `x`
  // and `y`, the stops come between the two hooks of `g`. Where the lines of
  // `s` fall is not read.
  fn assert_g_waited_for_x(family: &Family, log: &[String]) {
    assert_x_was_in_the_table_when_g_restarted(log);
    let of_g_x_and_y: Vec<&str> = log
      .iter()
      .map(String::as_str)
      .filter(|entry| ["g:", "x:", "y:"].iter().any(|label| entry.starts_with(label)))
      .collect();
    assert_eq!(of_g_x_and_y, ["g:pre_restart", "y:post_stop", "x:post_stop", "g:post_restart"], "{log:?}");
    assert!(family.system.is_actor_terminated(&family.x));
  }

  // R1
  #[test]
  fn a_restart_does_not_wait_for_a_child_the_system_stopped() {
    let mut family = family("Mark347R1", None, SupervisorStrategy::default_strategy(), false);
    family.system.stop(&family.x);
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    assert_g_did_not_wait_for_x(&family, &entries(&family.log));
  }

  // R2
  #[test]
  fn a_restart_does_not_wait_for_a_child_that_stopped_itself() {
    let mut family = family("Mark347R2", None, SupervisorStrategy::default_strategy(), false);
    family.x.tell("stop-self", family.x.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    assert_g_did_not_wait_for_x(&family, &entries(&family.log));
  }

  // R3. `s` keeps no mark of `x` either (`Children.scala:133`): were it
  // marked, `s` would wait for `x` in its own restart and never finish it.
  #[test]
  fn a_restart_does_not_wait_for_a_child_its_sibling_stopped() {
    let mut family = family("Mark347R3", None, SupervisorStrategy::default_strategy(), false);
    family.s.tell("stop-target", family.s.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    let log = entries(&family.log);
    assert_g_did_not_wait_for_x(&family, &log);
    assert_eq!(count(&log, "s:pre_restart"), 1, "{log:?}");
    assert_eq!(count(&log, "s:post_restart"), 1, "the restart of `s` did not finish: {log:?}");
    assert!(!family.system.is_actor_terminated(&family.s));
  }

  // R4. The reply is fraktor's rule (`stop_and_reply`): it reaches the
  // `reply_to`, here dead letters, once `x` has stopped and its watcher has
  // been told. Its dead letter names the stopped actor `x` as sender and
  // `reply_to` as recipient (#1927).
  #[test]
  fn a_restart_does_not_wait_for_a_child_that_stopped_itself_with_a_reply() {
    let mut family = family("Mark347R4", None, SupervisorStrategy::default_strategy(), false);
    let (watch_log, dead_log) = (Arc::clone(&family.log), Arc::clone(&family.log));
    // The sender and the recipient of each dead letter that carries a text.
    let ends: Arc<Mutex<Vec<(ActorRef, ActorRef)>>> = Arc::new(Mutex::new(Vec::new()));
    let collected_ends = Arc::clone(&ends);
    let watcher = family.system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<Terminated>().is_some() {
        watch_log.lock().unwrap().push(String::from("watcher:terminated"));
      }
    });
    let collector =
      family.system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
        if let Some(letter) = message.downcast_ref::<DeadLetter>() {
          if let Some(text) = letter.message().downcast_ref::<&'static str>() {
            dead_log.lock().unwrap().push(format!("dead:{text}"));
            collected_ends.lock().unwrap().push((letter.sender().clone(), letter.recipient().clone()));
          }
        }
      });
    family.system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
    family.system.watch(&watcher, &family.x);

    family.x.tell("reply-stop", family.x.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    let log = entries(&family.log);
    assert_g_did_not_wait_for_x(&family, &log);
    assert_eq!(log.iter().filter(|entry| entry.starts_with("dead:")).count(), 1, "{log:?}");
    assert!(position(&log, "x:post_stop") < position(&log, "watcher:terminated"), "{log:?}");
    assert!(position(&log, "watcher:terminated") < position(&log, "dead:bye"), "{log:?}");
    let reply_to = family.system.dead_letters();
    assert_eq!(*ends.lock().unwrap(), [(family.x.clone(), reply_to)], "the sender and the recipient of the reply");
  }

  // R5: a `PoisonPill` stops `x` from its own queue, which marks nothing
  // (`ActorCell.scala:595`). It already holds.
  #[test]
  fn a_restart_does_not_wait_for_a_child_a_poison_pill_stopped() {
    let mut family = family("Mark347R5", None, SupervisorStrategy::default_strategy(), false);
    family.x.tell(PoisonPill, family.x.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    assert_g_did_not_wait_for_x(&family, &entries(&family.log));
  }

  // R6. `g` did not wait for `x`, so `x` still holds its name when the
  // `post_restart` of `g` runs, and a new child of that name is refused as not
  // unique, as Pekko refuses it (`dungeon/ChildrenContainer.scala:142-144`).
  #[test]
  fn a_child_the_system_stopped_still_holds_its_name_in_the_post_restart() {
    let mut family = family("Mark347R6", None, SupervisorStrategy::default_strategy(), true);
    family.system.stop(&family.x);
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    let log = entries(&family.log);
    assert_x_was_in_the_table_when_g_restarted(&log);
    assert_eq!(count(&log, "g:respawn x ok"), 0, "the name of `x` was free: {log:?}");
    assert_eq!(count(&log, "g:respawn x refused"), 1, "{log:?}");
    assert_eq!(
      *family.refusals.lock().unwrap(),
      [ActorCreationError::InvalidName(InvalidActorNameException::name_taken("x"))],
      "`x` was refused for another reason than its name being held"
    );
    assert_g_did_not_wait_for_x(&family, &log);
  }

  // K1: `g` stops `x` itself in its `receive`.
  #[test]
  fn a_restart_waits_for_a_child_the_parent_stopped() {
    let mut family = family("Mark347K1", None, SupervisorStrategy::default_strategy(), false);
    family.g.tell("stop-target", family.g.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    assert_g_waited_for_x(&family, &entries(&family.log));
  }

  // K3: `g` decides Stop for the failure of `x` (`actor/FaultHandling.scala:677`).
  // The `boom-x` goes first, so that `g` decides it before it fails itself:
  // a failing `g` would keep the `Failed` until after its restart.
  #[test]
  fn a_restart_waits_for_a_child_the_parent_decided_to_stop() {
    let stop = SupervisorStrategy::one_for_one(10).with_decider(|_, _| Directive::Stop);
    let mut family = family("Mark347K3", Some(stop), SupervisorStrategy::default_strategy(), false);
    family.x.tell("boom-x", family.x.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    assert_g_waited_for_x(&family, &entries(&family.log));
  }

  // K4: an all-for-one Stop of `g` stops `x` and `s` (`actor/FaultHandling.scala:565`).
  #[test]
  fn a_restart_waits_for_the_children_an_all_for_one_stop_stopped() {
    let stop = SupervisorStrategy::all_for_one(10, RestartWindow::Unbounded).with_decider(|_, _| Directive::Stop);
    let mut family = family("Mark347K4", Some(stop), SupervisorStrategy::default_strategy(), false);
    family.x.tell("boom-x", family.x.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    assert_g_waited_for_x(&family, &entries(&family.log));
    assert!(family.system.is_actor_terminated(&family.s));
  }

  // K5: the first `boom-x` restarts `x`; the second, within the same window,
  // finds no restart left and stops it (`actor/FaultHandling.scala:677`).
  // The clock does not move.
  #[test]
  fn a_restart_waits_for_a_child_stopped_for_lack_of_a_restart() {
    let window =
      SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(Duration::from_secs(60)));
    let mut family = family("Mark347K5", None, window, false);
    family.x.tell("boom-x", family.x.clone());
    family.system.run_until_idle();
    let first = entries(&family.log);
    assert_eq!(count(&first, "x:pre_restart"), 1, "the first failure was not a restart: {first:?}");
    assert_eq!(count(&first, "x:post_restart"), 1, "the first failure was not a restart: {first:?}");
    assert_eq!(count(&first, "y:post_stop"), 0, "the restart of `x` stopped `y`: {first:?}");
    family.log.lock().unwrap().clear();

    family.x.tell("boom-x", family.x.clone());
    family.g.tell("boom", family.g.clone());
    family.system.run_until_idle();

    assert_g_waited_for_x(&family, &entries(&family.log));
  }

  // ----- a `Recreate` reaches a failed start that is stopping (#348)
  //
  // In Pekko a stopping actor is only suspended: `Termination` is not one of
  // the states that wait for children (`dungeon/ChildrenContainer.scala:58-60`),
  // so such an actor sets only `Failed` aside (`ActorCell.scala:515-520`). A
  // `Recreate` or a `Resume` therefore reaches a stopping actor whose start
  // failed, which has no instance, and creates it again once the children of
  // the failed attempt have gone (`dungeon/FaultHandling.scala:92-96`,
  // `:137-140`, `:158-178`). A stopping actor that is stopped again asks every
  // child to stop again (`:188`). Design of #234, section 11.13.24.
  //
  // The records and queues compared in full are in the order of the hand-run
  // dispatcher.

  // `c1`: fails its first `pre_start`, after making its child `g`. The
  // attempts are counted across the instances. Records its hooks, and every
  // `&str` it receives, as `c1:what`.
  #[derive(Clone)]
  struct FailsFirstStart {
    log: Log,
    attempts: Arc<AtomicUsize>,
    g: Props,
  }

  impl FailsFirstStart {
    fn props(log: &Log, g: Props) -> Props {
      let c1 = Self { log: Arc::clone(log), attempts: Arc::new(AtomicUsize::new(0)), g };
      Props::new(move || c1.clone())
    }

    fn record(&self, what: &str) {
      self.log.lock().unwrap().push(format!("c1:{what}"));
    }
  }

  impl Actor for FailsFirstStart {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
      self.record(&format!("pre_start {attempt}"));
      if attempt == 1 {
        context.actor_of(self.g.clone(), "g").expect("the name is free");
        panic!("c1 fails its first start");
      };
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        self.record(text);
      };
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.record("post_stop");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.record("pre_restart");
      context.stop_children();
      Ok(())
    }

    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.record("post_restart");
      self.pre_start(context)?;
      Ok(())
    }
  }

  // A `g` with a child of its own, `gg`: it ends only after `gg`, which is
  // after the decision of `c1`'s parent has reached `c1`.
  struct WithAChild {
    log: Log,
  }

  impl Actor for WithAChild {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(String::from("g:pre_start"));
      context.actor_of(Node::new("gg", &self.log).props(), "gg").expect("the name is free");
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.log.lock().unwrap().push(String::from("g:post_stop"));
      Ok(())
    }
  }

  fn g_with_a_child(log: &Log) -> Props {
    let log = Arc::clone(log);
    Props::new(move || WithAChild { log: Arc::clone(&log) })
  }

  // A strategy that gives `directive`, and records in `log` that it did.
  fn recording_decision(log: &Log, directive: Directive) -> SupervisorStrategy {
    let log = Arc::clone(log);
    SupervisorStrategy::one_for_one(10).with_decider(move |_, _| {
      let decision = match directive {
        | Directive::Resume => "decide:resume",
        | Directive::Restart => "decide:restart",
        | Directive::Stop => "decide:stop",
        | Directive::Escalate => "decide:escalate",
      };
      log.lock().unwrap().push(String::from(decision));
      directive
    })
  }

  // How R1 and R2 end: the actor created again stays suspended, so it neither
  // takes `hello` nor loses it, until it is stopped again.
  fn assert_suspended_until_stopped_again(system: &mut ActorSystem, log: &Log, dead: &Log, c1: &ActorRef) {
    log.lock().unwrap().clear();
    c1.tell("hello", c1.clone());
    system.run_until_idle();

    assert_eq!(entries(log), Vec::<String>::new(), "`c1` is not suspended");
    assert_eq!(entries(dead), Vec::<String>::new(), "`hello` went to dead letters");
    assert!(!system.is_actor_terminated(c1));

    log.lock().unwrap().clear();
    system.stop(c1);
    system.run_until_idle();

    assert_eq!(entries(log), ["c1:post_stop"]);
    assert_eq!(entries(dead), ["hello"]);
    assert!(system.is_actor_terminated(c1));
  }

  // R1: the parent's decision to restart `c1` reaches it while it stops.
  #[test]
  fn a_restart_decided_for_a_stopping_failed_start_creates_it_again() {
    let mut system = with_catcher("Stage4a348R1");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let parent = system.actor_of(Props::empty());
    system.run_until_idle();
    let c1 = system.downgrade().spawn_child(
      &parent,
      FailsFirstStart::props(&log, g_with_a_child(&log)),
      Some("c1"),
      recording_decision(&log, Directive::Restart),
    );
    // The `Terminate` waits behind the `Create`.
    system.stop(&c1);
    system.run_until_idle();

    let recorded = entries(&log);
    // The premise: the `Recreate` was queued for `c1` before `g` had gone.
    assert!(
      position(&recorded, "decide:restart") < position(&recorded, "g:post_stop"),
      "`g` had gone before the decision: {recorded:?}"
    );
    assert_eq!(
      recorded,
      [
        "c1:pre_start 1",
        "g:pre_start",
        "decide:restart",
        "gg:pre_start",
        "gg:post_stop",
        "g:post_stop",
        "c1:pre_start 2",
      ]
    );
    assert!(!system.is_actor_terminated(&c1));
    assert_suspended_until_stopped_again(&mut system, &log, &dead, &c1);
    let again =
      system.downgrade().try_spawn_child(&parent, Props::empty(), Some("c1"), SupervisorStrategy::default_strategy());
    assert!(again.is_ok(), "the name of the stopped `c1` is still taken");
  }

  // R2 and G1 start alike. `g0`, whose restart keeps its children, fails;
  // `c1`, made under it and stopped by the system before anything runs, fails
  // its first start. The second half of `g0`'s restart sends the survivor
  // `c1` a `Recreate`, and the same run of `g0` then decides `c1`'s failure
  // with `directive`.
  fn survivor_that_failed_to_start(system: &mut ActorSystem, log: &Log, directive: Directive) -> ActorRef {
    let p0 = system.actor_of(Props::empty());
    let g0 = spawn(
      system,
      &p0,
      &Node::new("g0", log).failing_on("boom").on_pre_restart(|_| {}),
      SupervisorStrategy::default_strategy(),
    );
    system.run_until_idle();
    log.lock().unwrap().clear();

    g0.tell("boom", g0.clone());
    let c1 = system.downgrade().spawn_child(
      &g0,
      FailsFirstStart::props(log, g_with_a_child(log)),
      Some("c1"),
      recording_decision(log, directive),
    );
    system.stop(&c1);
    system.run_until_idle();
    c1
  }

  // The premise of R2 and G1: `g0` decided `c1`'s failure after the second
  // half of its own restart, and before `g` had gone.
  fn assert_decided_between_the_restart_and_the_end_of_g(recorded: &[String], decision: &str) {
    assert!(
      position(recorded, "g0:post_restart") < position(recorded, decision),
      "the decision came before the `Recreate` of the restart of `g0`: {recorded:?}"
    );
    assert!(
      position(recorded, decision) < position(recorded, "g:post_stop"),
      "`g` had gone before the decision: {recorded:?}"
    );
  }

  // R2: the survivor, restarted by the decision as well, is created again for
  // the first `Recreate`, and restarted by the second, which it set aside
  // while it waited in `Creation`: `pre_restart` comes once, after the second
  // start.
  #[test]
  fn a_stopping_survivor_that_failed_to_start_is_created_again_and_then_restarted() {
    let mut system = with_catcher("Stage4a348R2");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let c1 = survivor_that_failed_to_start(&mut system, &log, Directive::Restart);

    let recorded = entries(&log);
    assert_decided_between_the_restart_and_the_end_of_g(&recorded, "decide:restart");
    assert_eq!(
      recorded,
      [
        "c1:pre_start 1",
        "g:pre_start",
        "g0:pre_restart",
        "g0:post_restart",
        "decide:restart",
        "gg:pre_start",
        "gg:post_stop",
        "g:post_stop",
        "c1:pre_start 2",
        "c1:pre_restart",
        "c1:post_restart",
        "c1:pre_start 3",
      ]
    );
    assert!(!system.is_actor_terminated(&c1));
    assert_suspended_until_stopped_again(&mut system, &log, &dead, &c1);
  }

  // G1: the decision to stop follows the `Recreate` in `c1`'s queue, ahead of
  // the end of `g`. Whether `c1` takes the `Recreate` and the stop then turns
  // the creation back, as in Pekko, or sets it aside, `c1` ends without a
  // second start. It already holds.
  #[test]
  fn a_survivor_that_failed_to_start_and_is_decided_to_stop_ends_without_a_second_start() {
    let mut system = with_catcher("Stage4a348G1");
    let dead = dead_letters_of(&mut system);
    let log = new_log();
    let c1 = survivor_that_failed_to_start(&mut system, &log, Directive::Stop);

    let recorded = entries(&log);
    assert_decided_between_the_restart_and_the_end_of_g(&recorded, "decide:stop");
    assert_eq!(
      recorded,
      [
        "c1:pre_start 1",
        "g:pre_start",
        "g0:pre_restart",
        "g0:post_restart",
        "decide:stop",
        "gg:pre_start",
        "gg:post_stop",
        "g:post_stop",
      ]
    );
    assert!(system.is_actor_terminated(&c1));
    c1.tell("hello", c1.clone());
    system.run_until_idle();
    assert_eq!(entries(&dead), ["hello"]);
  }

  type RestartMailbox = super::Mailbox<super::ActorCell>;

  // Records each installed instance. Only instance 2 raises a hook failure.
  struct FailsInPostRestart {
    log: Log,
    instance: usize,
    mailbox: Arc<Mutex<Weak<RestartMailbox>>>,
  }

  impl FailsInPostRestart {
    fn record(&self, what: &str) {
      self.log.lock().unwrap().push(format!("x:{what} {}", self.instance));
    }
  }

  impl Actor for FailsInPostRestart {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.record("pre_start");
      context.actor_of(g_with_a_child(&self.log), "g").expect("the name is free");
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      assert!(message.downcast_ref::<&'static str>() != Some(&"boom-x"), "x fails on boom-x");
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.record("post_stop");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.record("pre_restart");
      context.stop_children();
      Ok(())
    }

    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.record("post_restart");
      let mailbox = self.mailbox.lock().unwrap().upgrade().expect("x's mailbox is alive");
      if self.instance == 2 {
        context.actor_of(Node::new("k", &self.log).on_pre_restart(|_| {}).props(), "k").expect("the name is free");
        // This notice is ignored: x cannot be its own child. It is sent
        // while x processes g's notice, so it stays in the new mailbox batch
        // and must still be queued when the stashed Recreate runs.
        mailbox
          .system_enqueue(SystemMessage::DeathWatchNotification {
            actor: context.self_ref(),
            existence_confirmed: true,
            address_terminated: false,
          })
          .unwrap();
        panic!("x fails in post_restart");
      }
      if mailbox.has_system_messages() {
        self.record("new system batch pending on");
      };
      Ok(())
    }
  }

  #[test]
  fn g2_replays_the_kept_recreate_before_processing_the_parents_all_for_one_stop() {
    let mut system = with_catcher("Stage4a301G2");
    let log = new_log();
    let p0 = system.actor_of(Props::empty());
    let decisions = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&decisions);
    let strategy = SupervisorStrategy::all_for_one(10, RestartWindow::Unbounded).with_decider(move |child, _| {
      let mut decisions = observed.lock().unwrap();
      let directive = if decisions.is_empty() { Directive::Restart } else { Directive::Stop };
      decisions.push((child.clone(), directive));
      directive
    });
    let parent = spawn(
      &system,
      &p0,
      &Node::new("P", &log).failing_on("boom").on_pre_restart(|_| {}).supervising_with(strategy),
      SupervisorStrategy::default_strategy(),
    );
    system.run_until_idle();
    let instance_count = AtomicUsize::new(0);
    let mailbox_slot = Arc::new(Mutex::new(Weak::new()));
    let mailbox_for_actor = Arc::clone(&mailbox_slot);
    let observed = Arc::clone(&log);
    let (x, sibling) = {
      let executor = system.executor_for_test();
      let x = executor
        .spawn_named_child(
          &parent,
          Props::new(move || FailsInPostRestart {
            log: Arc::clone(&observed),
            instance: instance_count.fetch_add(1, Ordering::SeqCst) + 1,
            mailbox: Arc::clone(&mailbox_for_actor),
          }),
          "x",
        )
        .expect("x inherits the parent's strategy");
      let sibling = executor
        .spawn_named_child(&parent, Node::new("sibling", &log).on_pre_restart(|_| {}).props(), "sibling")
        .expect("the sibling inherits the parent's strategy");
      (x, sibling)
    };

    let notices = Arc::new(Mutex::new(Vec::<Terminated>::new()));
    let observed = Arc::clone(&notices);
    let watcher = system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if let Some(notice) = message.downcast_ref::<Terminated>() {
        observed.lock().unwrap().push(notice.clone());
      }
    });
    system.run_until_idle();
    system.watch(&watcher, &x);
    system.watch(&watcher, &sibling);
    log.lock().unwrap().clear();

    {
      let executor = system.executor_for_test();
      let mailbox = executor.mailbox_of(&x).unwrap();
      let parent_mailbox = executor.mailbox_of(&parent).unwrap();
      let [g] = executor.children_of(&x).try_into().expect("x has only the child it will wait for");
      *mailbox_slot.lock().unwrap() = Arc::downgrade(&mailbox);
      x.tell("boom-x", x.clone());
      parent.tell("boom", parent.clone());

      let completion = (0..24)
        .find_map(|_| {
          let task = ManualExecutor::pop(&executor.manual).expect("the last-child notification has not been processed");
          let runs_x = matches!(&*task.0, super::ManualTask::Run(run) if run.is_for(&mailbox));
          if runs_x && !executor.has_entry(&g) {
            Some(task)
          } else {
            run_popped_task(executor, task);
            None
          }
        })
        .expect("x's run after g has stopped");
      assert!(executor.is_waiting(&x), "x still waits for g's notice");
      mailbox
        .with_cell(|cell| {
          let stash = cell.system_stash();
          assert!(matches!(stash.front(), Some(SystemMessage::Suspend)));
          assert!(matches!(stash.get(1), Some(SystemMessage::Recreate { .. })));
          assert_eq!(stash.len(), 2);
        })
        .unwrap();
      assert_eq!(*decisions.lock().unwrap(), [(x.clone(), Directive::Restart)]);
      let waiting = entries(&log);
      assert!(position(&waiting, "gg:post_stop") < position(&waiting, "g:post_stop"));

      arm_observation(executor);
      observed_run_task(executor, completion);
      let child_turn = take_observation(executor).unwrap();
      let failed: Vec<_> = child_turn
        .iter()
        .filter_map(|(target, message)| match message {
          | SystemMessage::Failed(failure) if target == &parent && failure.child == x => Some(failure.cause_name),
          | _ => None,
        })
        .collect();
      let recorded = entries(&log);
      assert_eq!(failed, ["PostRestartException"], "the failed restart must notify the parent once: {recorded:?}");
      assert!(position(&recorded, "x:post_restart 2") < position(&recorded, "x:post_restart 3"));
      assert!(
        recorded.iter().any(|event| event == "x:new system batch pending on 3"),
        "the kept Recreate must run in g's systemInvoke before the mailbox takes its new batch: {recorded:?}"
      );
      assert!(!recorded.iter().any(|event| event == "x:pre_restart 2" || event.starts_with("x:post_stop")));
      assert!(!executor.is_terminating(&x), "the child may not stop itself on post_restart failure");
      assert!(!executor.is_actor_terminated(&x));
      assert!(notices.lock().unwrap().is_empty());

      let supervisor_run = (0..24)
        .find_map(|_| {
          let task = ManualExecutor::pop(&executor.manual).expect("the parent has not handled Failed");
          if matches!(&*task.0, super::ManualTask::Run(run) if run.is_for(&parent_mailbox)) {
            Some(task)
          } else {
            run_popped_task(executor, task);
            None
          }
        })
        .expect("the parent is scheduled to handle Failed");
      arm_observation(executor);
      observed_run_task(executor, supervisor_run);
      let stops: Vec<_> = take_observation(executor)
        .unwrap()
        .into_iter()
        .filter_map(|(target, message)| if matches!(message, SystemMessage::Terminate) { Some(target) } else { None })
        .collect();
      assert_eq!(*decisions.lock().unwrap(), [(x.clone(), Directive::Restart), (x.clone(), Directive::Stop)]);
      assert_eq!(stops.len(), 2);
      assert!(stops.contains(&x) && stops.contains(&sibling));
      assert!(!executor.is_actor_terminated(&x), "the parent only issues Stop in this run");
    }

    system.run_until_idle();
    let recorded = entries(&log);
    let x_stops: Vec<_> = recorded.iter().filter(|event| event.starts_with("x:post_stop")).collect();
    assert_eq!(x_stops, ["x:post_stop 3"]);
    assert!(position(&recorded, "k:pre_start") < position(&recorded, "k:post_stop"));
    assert!(recorded.iter().any(|event| event == "sibling:post_stop"));
    assert!(system.is_actor_terminated(&x));
    assert!(system.is_actor_terminated(&sibling));
    let notices = notices.lock().unwrap();
    assert_eq!(notices.len(), 2);
    for actor in [&x, &sibling] {
      assert_eq!(notices.iter().filter(|notice| notice.target() == actor && notice.existence_confirmed()).count(), 1);
    }
  }

  // `p` of R3: stops itself, then fails the same message, as
  // `StopsItselfThenFails` does. Records its hooks as `p:what`, around the
  // default `pre_restart` and `post_restart`.
  struct StopsItselfThenFailsAndRecords {
    log: Log,
  }

  impl StopsItselfThenFailsAndRecords {
    fn props(log: &Log) -> Props {
      let log = Arc::clone(log);
      Props::new(move || Self { log: Arc::clone(&log) })
    }

    fn record(&self, what: &str) {
      self.log.lock().unwrap().push(format!("p:{what}"));
    }
  }

  impl Actor for StopsItselfThenFailsAndRecords {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let me = context.self_ref();
      context.stop(&me);
      panic!("p fails after asking to stop");
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.record("post_stop");
      Ok(())
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _reason: &supervision::FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.record("pre_restart");
      context.stop_children();
      self.post_stop_with_context(context)?;
      Ok(())
    }

    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.record("post_restart");
      self.pre_start(context)?;
      Ok(())
    }
  }

  // The course of R3, under the default strategies. `c1` fails to start under
  // the top-level `p`, which decides to stop it; `p` then stops itself and
  // fails, so the `Recreate` of `/user` waits behind `p`'s own `Terminate`.
  fn stopping_parent_of_a_failed_start(name: &str) -> (ActorSystem, Log, ActorRef, ActorRef) {
    let mut system = with_catcher(name);
    let log = new_log();
    let p = system.actor_of(StopsItselfThenFailsAndRecords::props(&log));
    system.run_until_idle();
    let c1 = system.downgrade().spawn_child(
      &p,
      FailsFirstStart::props(&log, Node::new("g", &log).props()),
      Some("c1"),
      SupervisorStrategy::default_strategy(),
    );
    p.tell("stop and fail", p.clone());
    system.run_until_idle();
    (system, log, p, c1)
  }

  // What R4 and R4G start from: R3 has left `c1` created again, and `p`
  // waiting for it.
  fn assert_the_stopping_parent_is_stuck(system: &ActorSystem, log: &Log, p: &ActorRef, c1: &ActorRef) {
    let recorded = entries(log);
    assert!(recorded.contains(&String::from("c1:pre_start 2")), "`c1` was not created again: {recorded:?}");
    assert!(!system.is_actor_terminated(p), "`p` stopped before it was stopped again: {recorded:?}");
    assert!(!system.is_actor_terminated(c1), "`c1` stopped before it was stopped again: {recorded:?}");
  }

  // R3: the stopping `p` answers the `Recreate` by resuming its children
  // without a cause (`dungeon/FaultHandling.scala:115-117`), which creates
  // `c1` again, and waits for `c1`, which nobody asks to stop any more.
  #[test]
  fn a_stopping_parents_resume_creates_its_failed_start_again() {
    let (mut system, log, p, c1) = stopping_parent_of_a_failed_start("Stage4a348R3");

    let recorded = entries(&log);
    // The premise: `p` took the `Recreate` as a stopping actor, and did not
    // restart.
    assert!(
      !recorded.iter().any(|entry| entry == "p:pre_restart" || entry == "p:post_restart"),
      "`p` restarted while it stopped: {recorded:?}"
    );
    assert_eq!(recorded, ["c1:pre_start 1", "g:pre_start", "g:post_stop", "c1:pre_start 2"]);
    assert!(!system.is_actor_terminated(&p));
    assert!(!system.is_actor_terminated(&c1));
    c1.tell("hello", c1.clone());
    system.run_until_idle();
    let recorded = entries(&log);
    assert!(!recorded.contains(&String::from("c1:hello")), "`c1` is not suspended: {recorded:?}");
  }

  // R4: a second stop of the stuck `p` reaches the `c1` that was created
  // again, and both end, the child first.
  #[test]
  fn a_second_stop_ends_a_stuck_parent_after_its_child() {
    let (mut system, log, p, c1) = stopping_parent_of_a_failed_start("Stage4a348R4");
    assert_the_stopping_parent_is_stuck(&system, &log, &p, &c1);
    log.lock().unwrap().clear();

    system.stop(&p);
    system.run_until_idle();

    assert_eq!(entries(&log), ["c1:post_stop", "p:post_stop"]);
    assert!(system.is_actor_terminated(&c1));
    assert!(system.is_actor_terminated(&p));
  }

  // R4G: the same through `/user`, whose stop asks `p` to stop again, and the
  // system ends.
  #[test]
  fn stopping_the_user_guardian_ends_a_stuck_parent_and_the_system() {
    let (mut system, log, p, c1) = stopping_parent_of_a_failed_start("Stage4a348R4G");
    assert_the_stopping_parent_is_stuck(&system, &log, &p, &c1);
    log.lock().unwrap().clear();

    let user = ActorPath::from_string("fraktor://Stage4a348R4G").expect("the root of the system").with_child("user");
    system.actor_selection(&user).tell(PoisonPill, system.dead_letters());
    system.run_until_idle();

    assert_eq!(entries(&log), ["c1:post_stop", "p:post_stop"]);
    assert!(system.is_actor_terminated(&c1));
    assert!(system.is_actor_terminated(&p));
    assert!(system.is_terminated());
  }

  // The course of R3 on an executor of the test's own, whose mailboxes it can
  // read. Nothing has run since `c1` was made and `p` was told.
  fn stopping_parent_of_a_failed_start_on_an_executor(name: &str) -> (super::Executor, Log, ActorRef, ActorRef) {
    let executor = super::catching_executor(name);
    let log = new_log();
    let p = executor.try_spawn_user(StopsItselfThenFailsAndRecords::props(&log), None).expect("`p`");
    executor.run_until_idle();
    let c1 = executor.spawn_child(
      &p,
      FailsFirstStart::props(&log, Node::new("g", &log).props()),
      Some("c1"),
      SupervisorStrategy::default_strategy(),
    );
    p.tell("stop and fail", p.clone());
    (executor, log, p, c1)
  }

  // R3, the queue of `c1`: the `Terminate` of the decision, the `Suspend` of
  // `p`'s failure (`dungeon/FaultHandling.scala:225`), the `Terminate` of
  // `p`'s own stop, and the `Resume` without a cause that the stopping `p`
  // answers its `Recreate` with.
  #[test]
  fn a_stopping_parents_resume_reaches_its_failed_start_behind_the_suspend() {
    let (executor, log, _p, c1) = stopping_parent_of_a_failed_start_on_an_executor("Stage4a348R3Queue");
    // The failed start of `c1`, the failing run of `p`, the guardian decision,
    // and the resulting Recreate in `p`'s mailbox.
    for _ in 0..4 {
      let task = ManualExecutor::pop(&executor.manual).expect("the child, parent and guardian turns");
      run_popped_task(&executor, task);
    }
    assert_eq!(entries(&log), ["c1:pre_start 1"], "no further hook has run");

    let queued: Vec<&str> = executor
      .mailbox_of(&c1)
      .expect("`c1` is in the table")
      .close()
      .system
      .iter()
      .map(|message| match message {
        | SystemMessage::Terminate => "Terminate",
        | SystemMessage::Suspend => "Suspend",
        | SystemMessage::Resume { cause: None } => "Resume without a cause",
        | _ => "another message",
      })
      .collect();
    assert_eq!(queued, ["Terminate", "Suspend", "Terminate", "Resume without a cause"]);
  }

  // R3, the suspends left. `c1` took one for its failed start, one for its
  // stop and one for `p`'s `Suspend`, and its second creation undid one: two
  // are left. The second `Terminate` added none. `p` took one for its failure
  // and one for its stop, and its `Recreate` undid one.
  #[test]
  fn a_failed_start_created_again_keeps_two_suspends_and_its_stopping_parent_one() {
    let (executor, log, p, c1) = stopping_parent_of_a_failed_start_on_an_executor("Stage4a348R3Suspends");
    executor.run_until_idle();

    let recorded = entries(&log);
    assert!(recorded.contains(&String::from("c1:pre_start 2")), "`c1` was not created again: {recorded:?}");
    assert_eq!(executor.suspend_count_of(&c1), Some(2), "the suspends of `c1`");
    assert_eq!(executor.suspend_count_of(&p), Some(1), "the suspends of `p`");
  }

  // A report on the `AllDeadLetters` channel.
  #[derive(Debug, PartialEq)]
  enum Report {
    // A suppressed `Terminate`, with the sender and the recipient it names.
    SuppressedTerminate(ActorRef, ActorRef),
    // Any other report.
    Other(String),
  }

  // Collects every report on the `AllDeadLetters` channel.
  fn all_dead_letters_of(system: &mut ActorSystem) -> Arc<Mutex<Vec<Report>>> {
    let collected = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&collected);
    let collector =
      system.function_ref("all-dead-letters-collector", move |_: Option<&ActorRef>, message: Message| {
        let report = match message.downcast_ref::<SuppressedDeadLetter>() {
          | Some(letter)
            if matches!(letter.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Terminate)) =>
          {
            Report::SuppressedTerminate(letter.sender().clone(), letter.recipient().clone())
          },
          | _ => Report::Other(format!("{message:?}")),
        };
        sink.lock().unwrap().push(report);
      });
    system.event_stream().subscribe(Some(collector), EventClass::of::<AllDeadLetters>());
    collected
  }

  // A stopping actor that is stopped again passes the stop on again
  // (`dungeon/FaultHandling.scala:188`): `kk` gets a second `Terminate` from
  // `k`, finds it in the mailbox it closes on the first, and that one is
  // published as suppressed. Each actor still stops once.
  #[test]
  fn a_second_stop_of_a_stopping_actor_reaches_its_descendants_again() {
    let mut system = with_catcher("Stage4a348StopTwice");
    let log = new_log();
    let q = system.actor_of(Node::new("q", &log).props());
    let k = spawn(&system, &q, &Node::new("k", &log), SupervisorStrategy::default_strategy());
    let kk = spawn(&system, &k, &Node::new("kk", &log), SupervisorStrategy::default_strategy());
    system.run_until_idle();
    let notices = Arc::new(Mutex::new(Vec::new()));
    let told = Arc::clone(&notices);
    let watcher = system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if let Some(notice) = message.downcast_ref::<Terminated>() {
        told.lock().unwrap().push(notice.target().clone());
      }
    });
    for actor in [&q, &k, &kk] {
      system.watch(&watcher, actor);
    }
    system.run_until_idle();
    log.lock().unwrap().clear();
    let reports = all_dead_letters_of(&mut system);

    // `system.stop` on the top-level `q` would reach it through `/user`'s
    // `StopChild` (`ActorSystem.scala:970-979`), and the moment that arrives
    // is a scheduling matter. The rule under test is the one `stop` applies,
    // which the guardians and `ActorContext::stop` call, so it is reached
    // here directly.
    Executor::lend(system.executor_for_test(), |executor| executor.stop(&q));
    Executor::lend(system.executor_for_test(), |executor| executor.stop(&q));
    system.run_until_idle();

    assert_eq!(entries(&log), ["kk:post_stop", "k:post_stop", "q:post_stop"]);
    assert_eq!(*notices.lock().unwrap(), [kk.clone(), k.clone(), q.clone()], "the `Terminated`s");
    for actor in [&q, &k, &kk] {
      assert!(system.is_actor_terminated(actor));
    }
    assert_eq!(*reports.lock().unwrap(), [Report::SuppressedTerminate(kk, system.dead_letters())]);
  }
}

mod closed_mailbox_system_messages {
  use crate::kernel::actor;
  use crate::kernel::actor::actor_path;
  use crate::kernel::actor::dispatch_settings::PushTimeout;
  use crate::kernel::actor::supervision::ActorError;
  use crate::kernel::dispatch::calling_thread::ManualExecutor;
  use alloc::boxed::Box;
  use alloc::format;
  use core::any;
  use core::time::Duration;
  use fraktor_actor_kernel_domain::actor::Address;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::sync::Mutex;
  use std::sync::OnceLock;
  use std::vec;
  use std::vec::Vec;

  use super::{catching_executor, run_popped_task, ActorCell, RecoveryEventSink, RecoveryObservations};
  use crate::kernel::actor::actor_path::ActorPath;
  use crate::kernel::actor::actor_ref::ActorRef;
  use crate::kernel::actor::dead_letter::AllDeadLetters;
  use crate::kernel::actor::dead_letter::AnyDeadLetter;
  use crate::kernel::actor::dead_letter::DeadLetter;
  use crate::kernel::actor::dead_letter::DeadLetterSettings;
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
  use crate::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition};
  use crate::kernel::actor::supervision::FailureKind;
  use crate::kernel::actor::supervision::SupervisorStrategy;
  use crate::kernel::actor::Actor;
  use crate::kernel::actor::ActorContext;
  use crate::kernel::actor::Props;
  use crate::kernel::actor::Terminated;
  use crate::kernel::dispatch::mailbox::Mailbox;
  use crate::kernel::dispatch::Failure;
  use crate::kernel::dispatch::RestartCause;
  use crate::kernel::dispatch::SystemMessage;
  use crate::kernel::event::DeadLetterListener;
  use crate::kernel::event::EventClass;
  use crate::kernel::event::EventStreamBus;
  use crate::kernel::executor::Executor;
  use crate::kernel::message::Envelope;
  use crate::kernel::message::Message;
  use crate::kernel::sync::{Arc, Weak};
  use crate::kernel::tests::ChannelBoundary;

  // Replays specs/mailbox_close_drain.qnt on the stop of #323 (#739).
  mod mailbox_close_drain_mbt_test;
  // Replays specs/system_replay_tail.qnt on a replay that terminates (#884).
  mod system_replay_tail_mbt_test;

  /// The kind of a system message, without the handles inside it, so the
  /// comparisons below do not need `SystemMessage: PartialEq`.
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Kind {
    Create,
    Suspend,
    Resume,
    Recreate,
    Failed,
    Terminate,
    Supervise,
    Watch,
    Unwatch,
    DeathWatchNotification,
  }

  fn kind_of(message: &SystemMessage) -> Kind {
    match message {
      | SystemMessage::Create => Kind::Create,
      | SystemMessage::Suspend => Kind::Suspend,
      | SystemMessage::Resume { .. } => Kind::Resume,
      | SystemMessage::Recreate { .. } => Kind::Recreate,
      | SystemMessage::Failed(_) => Kind::Failed,
      | SystemMessage::Terminate => Kind::Terminate,
      | SystemMessage::Supervise { .. } => Kind::Supervise,
      | SystemMessage::Watch { .. } => Kind::Watch,
      | SystemMessage::Unwatch { .. } => Kind::Unwatch,
      | SystemMessage::DeathWatchNotification { .. } => Kind::DeathWatchNotification,
    }
  }

  type Reports = Arc<Mutex<Vec<Message>>>;

  fn with_dead_letter_bus(executor: Executor) -> (Executor, EventStreamBus) {
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());
    (executor, bus)
  }

  fn executor_with_reports() -> (Executor, EventStreamBus, Reports) {
    let address = Address::new("pekko", "ClosedSystemMessages");
    let root = actor_path::RootActorPath::new(address);
    let (executor, bus) =
      with_dead_letter_bus(Executor::new(ActorPath::from_root(root), Arc::new(ChannelBoundary::new())));
    let delivered: Reports = Arc::new(Mutex::new(Vec::new()));
    let inbox = delivered.clone();
    let collector = executor.function_ref("systemMessageCollector", move |_: Option<&ActorRef>, message: Message| {
      inbox.lock().unwrap().push(message);
    });
    bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
    (executor, bus, delivered)
  }

  struct Sink;

  impl Actor for Sink {
    fn receive(&mut self, _context: &mut actor::ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  /// Starts an actor and closes its mailbox without taking it out of the
  /// table, so a system message sent to it meets a closed mailbox exactly as
  /// a stop overtaking a `Resume` does. Returns the handle and any system
  /// message the mailbox held when it closed.
  fn actor_with_a_closed_mailbox(executor: &mut Executor) -> (ActorRef, Vec<SystemMessage>) {
    let target = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    executor.run_until_idle();
    let held = {
      let mailbox = executor.mailbox_of(&target).expect("the actor is in the table");
      mailbox.close().system
    };
    (target, held)
  }

  // Issue #297, design section 7.2, first case: a `Resume` for a closed
  // mailbox is `DeadLetter(Resume, target, target)`, and the listener writes
  // one `Message [..Resume]` line.
  //
  // The `Resume` is sent through `send_system`, the entry the design fixes
  // for a child of a restart or a resume (design section 5.4). After #297 the
  // `Err` of `Mailbox::system_send` goes to `route_closed_system_message`.
  #[test]
  fn a_resume_for_a_closed_mailbox_is_a_dead_letter_and_the_listener_logs_it() {
    let (mut executor, _bus, reports) = executor_with_reports();
    let (target, _held) = actor_with_a_closed_mailbox(&mut executor);

    executor.send_system(&target, SystemMessage::Resume { cause: None });

    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let event = AnyDeadLetter::from_message(&seen[0]).expect("a published dead letter");
    assert!(matches!(event, AnyDeadLetter::DeadLetter(_)));
    assert!(matches!(event.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Resume { cause: None })));
    assert_eq!(event.sender(), Some(&target));
    assert_eq!(event.recipient(), &target);
    let mut listener = DeadLetterListener::new(DeadLetterSettings::defaults(), executor.dead_letters());
    let line = listener
      .on_event(&event, Duration::ZERO, &|m| executor.dead_letters_shared.is_suppressed(m))
      .expect("the listener writes the Resume");
    let system_message = any::type_name::<SystemMessage>();
    let resume = format!("[{}::Resume]", system_message.strip_suffix("::SystemMessage").expect("the enum's own name"));
    assert!(line.contains(&resume), "the class name is the kind of the system message, not `SystemMessage`: {line}");
  }

  // Issue #297: `Create` for a closed mailbox is a plain
  // `DeadLetter(Create, target, target)`.
  #[test]
  fn a_create_for_a_closed_mailbox_is_a_dead_letter() {
    let (mut executor, _bus, reports) = executor_with_reports();
    let (target, _held) = actor_with_a_closed_mailbox(&mut executor);

    executor.send_system(&target, SystemMessage::Create);

    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let dead = seen[0].downcast_ref::<DeadLetter>().expect("a plain dead letter");
    assert!(matches!(dead.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Create)));
    assert_eq!(dead.sender(), &target);
    assert_eq!(dead.recipient(), &target);
  }

  // A parent is told of a started child only when it logs the child. One that
  // has stopped cannot take it, so `Supervise` is a dead letter, as the mailbox
  // of a stopped actor makes it upstream (`Mailboxes.scala:62-63`).
  #[test]
  fn a_started_child_of_a_closed_mailbox_announces_itself_to_dead_letters() {
    let (mut executor, _bus, reports) = executor_with_reports();
    let (parent, _held) = actor_with_a_closed_mailbox(&mut executor);

    let child = executor.spawn_child(&parent, Props::new(|| Sink), None, SupervisorStrategy::default_strategy());

    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let dead = seen[0].downcast_ref::<DeadLetter>().expect("a plain dead letter");
    let Some(SystemMessage::Supervise { child: announced }) = dead.message().downcast_ref::<SystemMessage>() else {
      panic!("the dead letter should announce the child");
    };
    assert_eq!(announced, &child);
    assert_eq!(dead.recipient(), &parent);
  }

  // Issue #297: `Terminate` and `DeathWatchNotification` for a closed
  // mailbox are suppressed, and the dead letter listener does not count them.
  //
  // `DeathWatchNotification` is the kind Pekko suppresses, and the commander
  // decided it is suppressed too (design section 6, decision 5).
  #[test]
  fn terminate_and_death_watch_notification_for_a_closed_mailbox_are_suppressed() {
    let (mut executor, _bus, reports) = executor_with_reports();
    let (target, _held) = actor_with_a_closed_mailbox(&mut executor);
    let (child, _held) = actor_with_a_closed_mailbox(&mut executor);
    let dead_letters = executor.dead_letters();

    executor.send_system(&target, SystemMessage::Terminate);
    executor.send_system(
      &target,
      SystemMessage::DeathWatchNotification {
        actor: child.clone(),
        existence_confirmed: true,
        address_terminated: false,
      },
    );

    executor.send_system(&target, SystemMessage::Resume { cause: None });

    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 3);
    let terminate = AnyDeadLetter::from_message(&seen[0]).expect("a published Terminate");
    let terminated_child = AnyDeadLetter::from_message(&seen[1]).expect("a published notice");
    assert!(matches!(terminate.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Terminate)));
    // A notice for a mailbox that has closed is published as the
    // `Terminated` itself, whose payload the dead letter rules suppress.
    assert!(
      terminated_child.message().downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &child),
      "the notice is published as the Terminated it carries"
    );

    let mut listener = DeadLetterListener::new(DeadLetterSettings::defaults(), dead_letters.clone());
    let is_suppressed = |m: &Message| executor.dead_letters_shared.is_suppressed(m);
    for event in [terminate, terminated_child] {
      assert!(matches!(event, AnyDeadLetter::Suppressed(_)), "expected SuppressedDeadLetter");
      assert_eq!(event.sender(), Some(&target));
      assert_eq!(event.recipient(), &dead_letters);
      assert!(listener.on_event(&event, Duration::ZERO, &is_suppressed).is_none());
    }
    let resume = AnyDeadLetter::from_message(&seen[2]).expect("a published Resume");
    let line = listener.on_event(&resume, Duration::ZERO, &is_suppressed).expect("the listener logs Resume");
    assert!(line.contains("[1] dead letters encountered"), "the suppressed events must not count: {line}");
  }

  /// What the stop-time clean-up routed, in the order it reached dead
  /// letters: a normal message by its text, a system message by its kind.
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Step {
    Text(&'static str),
    System(Kind),
  }

  fn stop_steps(reports: &Reports, owner: Option<&ActorRef>) -> Vec<Step> {
    reports
      .lock()
      .unwrap()
      .iter()
      .map(|message| AnyDeadLetter::from_message(message).expect("a dead letter event"))
      .filter(|event| owner.is_none_or(|owner| event.recipient() == owner || event.sender() == Some(owner)))
      .map(|event| {
        if let Some(&text) = event.message().downcast_ref::<&'static str>() {
          Step::Text(text)
        } else {
          Step::System(kind_of(event.message().downcast_ref::<SystemMessage>().expect("a system message")))
        }
      })
      .collect()
  }

  /// Stashes every message, so a stop has a stash to route.
  struct StashEverything;

  impl Actor for StashEverything {
    fn receive(&mut self, context: &mut actor::ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      context.stash();
      Ok(())
    }
  }

  // Pekko acquires Terminate and Resume in the same drain. Resume reaches
  // dead letters after close has cleaned up the normal envelopes. With
  // one-at-a-time dequeue it is still on the queue at close and goes earlier.
  #[test]
  fn issue323_stop_routes_the_acquired_system_tail_after_normal_cleanup() {
    let (executor, _bus, reports) = executor_with_reports();
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded3", MailboxDefinition::bounded(3, 20).with_push_timeout(PushTimeout::ZERO));
    executor.set_dispatch_settings(settings);
    let owner = executor.try_spawn_user(Props::new(|| StashEverything).with_dispatcher("bounded3"), None).unwrap();
    let sender = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    for text in ["a", "b", "c"] {
      owner.tell(text, sender.clone());
    }
    executor.run_until_idle();
    // Two more envelopes stay in the queue while the stop runs.
    owner.tell("late1", sender.clone());
    owner.tell("late2", sender);
    executor.stop(&owner);
    let mailbox = executor.mailbox_of(&owner).expect("the actor is in the table");
    assert!(Mailbox::system_send(&mailbox, SystemMessage::Resume { cause: None }).is_ok());

    executor.run_until_idle();

    assert_eq!(
      stop_steps(&reports, None),
      std::vec![
        Step::Text("b"),
        Step::Text("a"),
        Step::Text("c"),
        Step::Text("late1"),
        Step::Text("late2"),
        Step::System(Kind::Resume),
      ],
      "overflow, normal cleanup, then the acquired system tail"
    );
  }

  type HeldMailbox = Arc<OnceLock<Weak<Mailbox<ActorCell>>>>;

  struct SendsOnStop {
    mailbox: HeldMailbox,
    stop_calls: Arc<AtomicUsize>,
    received: Arc<Mutex<Vec<&'static str>>>,
    fail_hook: bool,
  }

  impl Actor for SendsOnStop {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      self.received.lock().unwrap().push(*message.downcast_ref::<&'static str>().unwrap());
      context.stash();
      Ok(())
    }

    fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.stop_calls.fetch_add(1, Ordering::SeqCst);
      let mailbox = self.mailbox.get().unwrap().upgrade().unwrap();
      assert!(Mailbox::system_send(&mailbox, SystemMessage::Create).is_ok());
      assert!(Mailbox::system_send(&mailbox, SystemMessage::Suspend).is_ok());
      context.unstash_all();
      assert!(!self.fail_hook, "post_stop fails after unstash");
      Ok(())
    }
  }

  fn closed_cause(id: &'static str) -> RestartCause {
    RestartCause {
      cause_name: "ClosedMailbox",
      cause_type: "&str",
      message: id.into(),
      cause_payload: None,
      actor_path: None,
    }
  }

  fn closed_recreate(id: &'static str) -> SystemMessage {
    SystemMessage::Recreate { cause: closed_cause(id) }
  }

  fn check_mixed_stop(fail_hook: bool, send_during_cleanup: bool) {
    let (executor, bus) = with_dead_letter_bus(catching_executor("ClosedSystemMessages"));
    let failures = Arc::new(Mutex::new(RecoveryObservations::default()));
    executor.set_event_sink(Arc::new(RecoveryEventSink(failures.clone())));
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded3", MailboxDefinition::bounded(3, 20).with_push_timeout(PushTimeout::ZERO));
    executor.set_dispatch_settings(settings);
    let held = HeldMailbox::default();
    let stop_calls = Arc::new(AtomicUsize::new(0));
    let received = Arc::new(Mutex::new(Vec::new()));
    let (actor_mailbox, actor_stop_calls, actor_received) = (held.clone(), stop_calls.clone(), received.clone());
    let owner = executor
      .try_spawn_user(
        Props::new(move || SendsOnStop {
          mailbox: actor_mailbox.clone(),
          stop_calls: actor_stop_calls.clone(),
          received: actor_received.clone(),
          fail_hook,
        })
        .with_dispatcher("bounded3"),
        None,
      )
      .unwrap();
    let sender = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    executor.run_until_idle();
    let mailbox = executor.mailbox_of(&owner).unwrap();
    assert!(held.set(Arc::downgrade(&mailbox)).is_ok());

    // The registered strategy owns this token. A subscriber can therefore
    // observe removal of the executor entry without borrowing the executor.
    let token = Arc::new("the stop fixture has no child");
    let entry_token = Arc::downgrade(&token);
    executor.register_parent_strategy(
      owner.clone(),
      SupervisorStrategy::default_strategy().with_child_terminated(move |_, _, _| panic!("{}", *token)),
    );
    assert!(entry_token.upgrade().is_some());

    let observed = Arc::new(Mutex::new(Vec::new()));
    let recorded = observed.clone();
    let (target, original_sender) = (owner.clone(), sender.clone());
    let (route, dead_letters) = (executor.dead_letters_shared.clone(), executor.dead_letters());
    let collector = executor.function_ref("stopOrderCollector", move |_: Option<&ActorRef>, message: Message| {
      let event = AnyDeadLetter::from_message(&message).expect("subscribed to both dead letter classes");
      if let Some(&text) = event.message().downcast_ref::<&'static str>() {
        assert!(matches!(event, AnyDeadLetter::DeadLetter(_)));
        assert_eq!(event.sender(), Some(&original_sender));
        assert_eq!(event.recipient(), &target);
        recorded.lock().unwrap().push((text, entry_token.upgrade().is_some()));
        return;
      }
      let system = event.message().downcast_ref::<SystemMessage>().expect("system message or text");
      assert_eq!(event.sender(), Some(&target));
      let id = match system {
        | SystemMessage::Create => "Q1",
        | SystemMessage::Suspend => "Q2",
        | SystemMessage::Resume { cause: None } => "R1",
        | SystemMessage::Resume { cause: Some(cause) } => {
          assert_eq!(cause.cause_name, "ClosedMailbox");
          assert_eq!(cause.cause_type, "&str");
          assert_eq!(cause.message, "R2");
          "R2"
        },
        | SystemMessage::Terminate => "T2",
        | SystemMessage::Recreate { cause } => {
          assert_eq!(cause.cause_name, "ClosedMailbox");
          assert_eq!(cause.cause_type, "&str");
          match cause.message.text().unwrap_or_default() {
            | "C" => "C",
            | "afterRun" => "afterRun",
            | other => panic!("unexpected Recreate cause: {other}"),
          }
        },
        | other => panic!("unexpected system message: {other:?}"),
      };
      if matches!(system, SystemMessage::Terminate) {
        assert!(matches!(event, AnyDeadLetter::Suppressed(_)));
        assert_eq!(event.recipient(), &dead_letters);
      } else {
        assert!(matches!(event, AnyDeadLetter::DeadLetter(_)));
        assert_eq!(event.recipient(), &target);
      }
      recorded.lock().unwrap().push((id, entry_token.upgrade().is_some()));
      if send_during_cleanup && id == "Q1" {
        let mailbox = held.get().unwrap().upgrade().unwrap();
        let rejected = Mailbox::system_send(&mailbox, closed_recreate("C")).expect_err("closed during cleanup");
        route.route_system_undeliverable(rejected, target.clone(), &dead_letters);
      }
    });
    bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());

    for text in ["a", "b", "c"] {
      owner.tell(text, sender.clone());
    }
    executor.run_until_idle();
    for text in ["late1", "late2"] {
      owner.tell(text, sender.clone());
    }
    executor.stop(&owner);
    for cause in [None, Some(closed_cause("R2"))] {
      assert!(Mailbox::system_send(&mailbox, SystemMessage::Resume { cause }).is_ok());
    }
    assert!(Mailbox::system_send(&mailbox, SystemMessage::Terminate).is_ok());
    executor.run_until_idle();

    assert_eq!(stop_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*received.lock().unwrap(), ["a", "b", "c"]);
    assert_eq!(failures.lock().unwrap().events.len(), usize::from(fail_hook));
    assert!(!executor.has_entry(&owner));
    let stop_events = observed.lock().unwrap().clone();
    let rejected = Mailbox::system_send(&mailbox, closed_recreate("afterRun")).expect_err("closed after the run");
    executor.route_closed_system_message(rejected, owner);
    executor.run_until_idle();
    let mut with_post_close = stop_events.clone();
    with_post_close.push(("afterRun", false));
    assert_eq!(*observed.lock().unwrap(), with_post_close);

    let mut expected = vec!["b", "a", "Q1", "Q2", "c", "late1", "late2", "R1", "R2", "T2"];
    if send_during_cleanup {
      expected.insert(3, "C");
      let queued_and_reentrant: Vec<_> =
        stop_events.iter().filter(|(id, _)| matches!(*id, "Q1" | "C" | "Q2")).copied().collect();
      assert_eq!(queued_and_reentrant, [("Q1", true), ("C", true), ("Q2", true)]);
    }
    assert_eq!(
      stop_events.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
      expected,
      "queued system messages and normal cleanup precede the acquired system tail: {stop_events:?}"
    );
    assert_eq!(&stop_events[stop_events.len() - 3..], [("R1", false), ("R2", false), ("T2", false)]);
  }

  #[test]
  fn issue323_stop_routes_both_system_lists_in_order() {
    check_mixed_stop(false, false);
  }

  #[test]
  fn issue323_caught_stop_hook_failure_keeps_both_system_lists() {
    check_mixed_stop(true, false);
  }

  #[test]
  fn issue323_a_reentrant_send_to_the_closed_mailbox_is_routed_once() {
    check_mixed_stop(false, true);
  }

  fn check_last_child_cleanup(with_tail: bool) {
    let (executor, _bus, reports) = executor_with_reports();
    let parent = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    let child =
      executor.spawn_child(&parent, Props::new(|| Sink), Some("child"), SupervisorStrategy::default_strategy());
    executor.run_until_idle();
    let mailbox = executor.mailbox_of(&parent).unwrap();
    let child_mailbox = executor.mailbox_of(&child).unwrap();

    executor.stop(&parent);
    assert!(Mailbox::system_send(&mailbox, SystemMessage::Suspend).is_ok());
    let parent_run = ManualExecutor::pop_run(&executor.manual).expect("parent stop is scheduled");
    assert!(parent_run.is_for(&mailbox));
    run_popped_task(&executor, (parent_run.into(), None));
    assert!(!mailbox.is_closed());
    assert_eq!(mailbox.suspend_count(), 2, "the system message after Terminate was invoked");
    assert!(executor.is_terminating(&parent));
    assert!(stop_steps(&reports, Some(&parent)).is_empty());

    let child_run = ManualExecutor::pop_run(&executor.manual).expect("child stop is scheduled");
    assert!(child_run.is_for(&child_mailbox));
    run_popped_task(&executor, (child_run.into(), None));
    assert!(child_mailbox.is_closed());
    assert!(!mailbox.is_closed());
    assert!(mailbox.has_system_messages(), "the last child's notification is queued");
    assert!(Mailbox::send(&mailbox, Envelope::new(parent.clone(), Message::new("pending"), parent.clone())).is_ok());
    if with_tail {
      assert!(Mailbox::system_send(&mailbox, SystemMessage::Resume { cause: None }).is_ok());
    }
    executor.run_until_idle();

    assert!(mailbox.is_closed());
    assert!(!executor.has_entry(&parent));
    let mut expected = vec![Step::Text("pending")];
    if with_tail {
      expected.push(Step::System(Kind::Resume));
    }
    assert_eq!(stop_steps(&reports, Some(&parent)), expected);
  }

  #[test]
  fn issue323_last_child_notification_routes_its_acquired_tail_after_cleanup() {
    check_last_child_cleanup(true);
  }

  #[test]
  fn issue323_last_child_notification_cleans_up_with_no_acquired_tail() {
    check_last_child_cleanup(false);
  }

  // Issue #297, design section 7.2, fifth case: the `Terminate` that `stop`
  // sends directly (the `system_send` the design calls out) to a mailbox that
  // is already closed is suppressed, not dropped.
  #[test]
  fn a_terminate_that_stop_sends_to_a_closed_mailbox_is_suppressed() {
    let (mut executor, _bus, reports) = executor_with_reports();
    let (target, _held) = actor_with_a_closed_mailbox(&mut executor);
    let dead_letters = executor.dead_letters();

    executor.stop(&target);

    let seen = reports.lock().unwrap();
    assert!(
      seen.iter().any(|message| message.downcast_ref::<SuppressedDeadLetter>().is_some_and(|dead| {
        matches!(dead.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Terminate))
          && dead.sender() == &target
          && dead.recipient() == &dead_letters
      })),
      "stop routed the Terminate of a closed mailbox as a suppressed dead letter: {seen:?}"
    );
  }

  // Issue #445 (RED -> GREEN): when an actor terminates mid-replay inside
  // `Executor::system_invoke`, remaining non-suppressed messages in the local
  // replay queue must be routed to dead letters in FIFO order with
  // `dead_letters` as both sender and recipient (Pekko's
  // `ActorCell.sendAllToDeadLetters`, `ActorCell.scala:506-513, 550`).
  #[test]
  fn system_invoke_routes_remaining_replay_messages_to_dead_letters_in_order() {
    let (executor, _bus, reports) = executor_with_reports();
    let actor = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    let dead_letters = executor.dead_letters();
    executor.run_until_idle();

    executor.send_system(&actor, SystemMessage::Suspend);
    executor.run_until_idle();
    assert_eq!(executor.mailbox_of(&actor).expect("actor is alive").suspend_count(), 1);
    executor
      .mailbox_of(&actor)
      .and_then(|mailbox| {
        mailbox.with_cell_mut(|cell| {
          cell.push_system_stash(SystemMessage::Terminate);
          cell.push_system_stash(SystemMessage::Resume { cause: None });
          cell.push_system_stash(SystemMessage::Suspend);
        })
      })
      .expect("actor is alive");

    executor.send_system(&actor, SystemMessage::Resume { cause: None });
    executor.run_until_idle();

    assert!(!executor.has_entry(&actor), "actor must be terminated");
    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 2, "expected Resume and Suspend in dead letters: {seen:?}");

    let first = seen[0].downcast_ref::<DeadLetter>().expect("first replay tail must be a plain DeadLetter");
    assert!(matches!(first.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Resume { cause: None })));
    assert_eq!(first.sender(), &dead_letters);
    assert_eq!(first.recipient(), &dead_letters);

    let second = seen[1].downcast_ref::<DeadLetter>().expect("second replay tail must be a plain DeadLetter");
    assert!(matches!(second.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Suspend)));
    assert_eq!(second.sender(), &dead_letters);
    assert_eq!(second.recipient(), &dead_letters);
  }

  // Issue #445 (RED -> GREEN): remaining suppressed system messages
  // (`Terminate`, `DeathWatchNotification`) in the local replay queue must be
  // published as `SuppressedDeadLetter` (and observed via `AllDeadLetters`)
  // in FIFO order with `dead_letters` as both sender and recipient.
  #[test]
  fn system_invoke_routes_remaining_suppressed_replay_messages_as_suppressed_dead_letters() {
    let (executor, bus, reports) = executor_with_reports();
    bus.declare_subclass(EventClass::of::<SuppressedDeadLetter>(), EventClass::of::<AllDeadLetters>());
    let all_reports: Reports = Arc::new(Mutex::new(Vec::new()));
    let all_inbox = Arc::clone(&all_reports);
    let all_collector =
      executor.function_ref("allDeadLettersCollector", move |_: Option<&ActorRef>, message: Message| {
        all_inbox.lock().unwrap().push(message);
      });
    bus.subscribe(Some(all_collector), EventClass::of::<AllDeadLetters>());

    let actor = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    let child = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    let dead_letters = executor.dead_letters();
    executor.run_until_idle();

    executor.send_system(&actor, SystemMessage::Suspend);
    executor.run_until_idle();
    assert_eq!(executor.mailbox_of(&actor).expect("actor is alive").suspend_count(), 1);
    executor
      .mailbox_of(&actor)
      .and_then(|mailbox| {
        mailbox.with_cell_mut(|cell| {
          cell.push_system_stash(SystemMessage::Terminate);
          cell.push_system_stash(SystemMessage::Terminate);
          cell.push_system_stash(SystemMessage::DeathWatchNotification {
            actor: child.clone(),
            existence_confirmed: true,
            address_terminated: false,
          });
        })
      })
      .expect("actor is alive");

    executor.send_system(&actor, SystemMessage::Resume { cause: None });
    executor.run_until_idle();

    assert!(!executor.has_entry(&actor), "actor must be terminated");
    for (label, bucket) in [("SuppressedDeadLetter", &reports), ("AllDeadLetters", &all_reports)] {
      let seen = bucket.lock().unwrap();
      assert_eq!(seen.len(), 2, "{label}: expected Terminate and DeathWatchNotification: {seen:?}");

      let first =
        seen[0].downcast_ref::<SuppressedDeadLetter>().expect("first replay tail must be a SuppressedDeadLetter");
      assert!(matches!(first.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Terminate)));
      assert_eq!(first.sender(), &dead_letters);
      assert_eq!(first.recipient(), &dead_letters);

      let second =
        seen[1].downcast_ref::<SuppressedDeadLetter>().expect("second replay tail must be a SuppressedDeadLetter");
      let notice =
        second.message().downcast_ref::<Terminated>().expect("DeathWatchNotification surfaces as Terminated");
      assert_eq!(notice.target(), &child);
      assert_eq!(second.sender(), &dead_letters);
      assert_eq!(second.recipient(), &dead_letters);
    }
  }

  // Issue #445 (GREEN guard): system messages still in `cell.system_stash`
  // when `Terminate` closes the actor are discarded with the cell rather
  // than routed to dead letters (Pekko's `clearFieldsForTermination` calls
  // `unstashAll()` and drops the result at `ActorCell.scala:742`).
  #[test]
  fn terminate_discards_stashed_system_messages_without_dead_letters() {
    let (executor, _bus, reports) = executor_with_reports();
    let actor = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    let child = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    executor.run_until_idle();

    executor.send_system(&actor, SystemMessage::Suspend);
    executor.run_until_idle();
    assert_eq!(executor.mailbox_of(&actor).expect("actor is alive").suspend_count(), 1);

    executor.send_system(
      &actor,
      SystemMessage::Failed(Box::new(Failure {
        child,
        kind: FailureKind::MessageHandling,
        cause_name: "RuntimeException",
        message: Some("stashed failure".into()),
        cause_type: "&str",
        cause_payload: None,
        original_actor: None,
        initialization_path: None,
        restart_cause: None,
        escalation: false,
      })),
    );
    executor.run_until_idle();
    executor
      .mailbox_of(&actor)
      .and_then(|mailbox| {
        mailbox.with_cell(|cell| {
          let stash = cell.system_stash();
          assert_eq!(stash.len(), 1, "Failed must be stashed while suspended");
          assert!(matches!(stash.front(), Some(SystemMessage::Failed(_))));
        })
      })
      .expect("actor is alive");

    executor.send_system(&actor, SystemMessage::Terminate);
    executor.run_until_idle();

    assert!(!executor.has_entry(&actor), "actor must be terminated");
    assert!(reports.lock().unwrap().is_empty(), "stashed system messages must be discarded without dead letters");
  }

  // Issue #445 (GREEN guard): a system message left in the mailbox's acquired
  // batch after `Terminate` still uses the actor itself as sender and
  // recipient (Pekko's `Mailbox.scala:322-341`), distinct from the local
  // replay tail routed with `dead_letters`.
  #[test]
  fn mailbox_batch_tail_keeps_actor_self_as_recipient_distinct_from_replay_tail() {
    let (executor, _bus, reports) = executor_with_reports();
    let actor = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
    let dead_letters = executor.dead_letters();
    executor.run_until_idle();

    executor.stop(&actor);
    let mailbox = executor.mailbox_of(&actor).expect("actor is alive");
    assert!(Mailbox::system_send(&mailbox, SystemMessage::Resume { cause: None }).is_ok());

    executor.run_until_idle();

    assert!(!executor.has_entry(&actor), "actor must be terminated");
    let seen = reports.lock().unwrap();
    assert_eq!(seen.len(), 1, "expected one dead letter for the batch tail: {seen:?}");
    let dead = seen[0].downcast_ref::<DeadLetter>().expect("batch tail Resume must be a plain DeadLetter");
    assert!(matches!(dead.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Resume { cause: None })));
    assert_eq!(dead.sender(), &actor);
    assert_eq!(dead.recipient(), &actor);
    assert_ne!(dead.recipient(), &dead_letters);
  }
}

// A send that a full bounded mailbox refuses.
//
// Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f), with a push
// time-out of zero as `bounded-capacity:` mailboxes have
// (`dispatch/Mailboxes.scala`, lines 221 to 225): `BoundedMailbox`
// (`dispatch/Mailbox.scala`, lines 729 to 750) makes a queue whose
// `enqueue` (lines 584 to 591) offers the envelope and, when there is no
// room, tells `DeadLetter(handle.message, handle.sender, receiver)` to
// `deadLetters` on the sender's thread. The dead letters handle publishes
// that `DeadLetter` as it is (`actor/ActorRef.scala`, line 711), so the
// recipient is the full actor.
//
// The system gives every actor an unbounded queue, so the public API cannot
// fill a mailbox. The test builds a mailbox over a `BoundedQueue` with the
// executor's dead letter route and sends through its handle. A test through
// the public API belongs to the work that installs bounded mailboxes
// (issues #246 and #256).
mod full_bounded_mailbox {
  use core::iter;
  use std::sync::Mutex;
  use std::vec::Vec;

  use crate::kernel::actor::actor_path::ActorPath;
  use crate::kernel::actor::actor_path::RootActorPath;
  use crate::kernel::actor::actor_ref::ActorRef;
  use crate::kernel::actor::dead_letter::DeadLetter;
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
  use crate::kernel::dispatch::mailbox::Mailbox;
  use crate::kernel::dispatch::message_queue::BoundedQueue;
  use crate::kernel::dispatch::message_queue::MessageQueue;
  use crate::kernel::dispatch::RunLimits;
  use crate::kernel::dispatch::Throughput;
  use crate::kernel::event::EventClass;
  use crate::kernel::event::EventStreamBus;
  use crate::kernel::executor::Executor;
  use crate::kernel::message::Message;
  use crate::kernel::sync::Arc;
  use crate::kernel::sync::SpinLockFactory;
  use crate::kernel::tests::ChannelBoundary;
  use fraktor_actor_kernel_domain::actor::Address;

  // What a subscriber saw: the kind of event, the payload, the sender and
  // the recipient.
  #[derive(Debug, PartialEq, Eq)]
  struct Seen {
    kind: &'static str,
    payload: Option<&'static str>,
    sender: ActorRef,
    recipient: ActorRef,
  }

  fn text_of(message: &Message) -> Option<&'static str> {
    message.downcast_ref::<&'static str>().copied()
  }

  #[test]
  fn a_full_bounded_mailbox_routes_each_refused_send_to_dead_letters_before_tell_returns() {
    let root = RootActorPath::new(Address::new("pekko", "FullBoundedMailbox"));
    let executor = Executor::new(ActorPath::from_root(root), Arc::new(ChannelBoundary::new()));
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());

    let log: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&log);
    let collector = executor.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
      let seen = if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        Seen {
          kind: "DeadLetter",
          payload: text_of(letter.message()),
          sender: letter.sender().clone(),
          recipient: letter.recipient().clone(),
        }
      } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
        Seen {
          kind: "SuppressedDeadLetter",
          payload: text_of(letter.message()),
          sender: letter.sender().clone(),
          recipient: letter.recipient().clone(),
        }
      } else {
        return;
      };
      sink.lock().unwrap().push(seen);
    });
    bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
    let sender = executor.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

    // A mailbox of capacity 2 with no actor in it. The executor is never
    // driven, so nothing leaves the queue.
    let queue = Arc::new(BoundedQueue::new(2, &SpinLockFactory));
    let mailbox = Arc::new(Mailbox::for_actor(
      queue.clone(),
      RunLimits::new(Throughput::new(super::MANUAL_THROUGHPUT)),
      Arc::downgrade(&executor.manual),
      Arc::clone(&executor.refused_route),
    ));
    let path = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "FullBoundedMailbox"))).with_child("full");
    let target = ActorRef::for_mailbox(super::next_actor_id(), path, mailbox);

    target.tell("first", sender.clone());
    target.tell("second", sender.clone());
    assert!(log.lock().unwrap().is_empty(), "the sends within the capacity are accepted");

    let refused = |payload: &'static str| Seen {
      kind: "DeadLetter",
      payload: Some(payload),
      sender: sender.clone(),
      recipient: target.clone(),
    };
    target.tell("third", sender.clone());
    assert_eq!(
      *log.lock().unwrap(),
      [refused("third")],
      "the first send over the capacity is a dead letter before tell returns"
    );
    target.tell("fourth", sender.clone());
    assert_eq!(
      *log.lock().unwrap(),
      [refused("third"), refused("fourth")],
      "each send over the capacity is one dead letter, in the order sent"
    );

    let queued: Vec<Option<&'static str>> =
      iter::from_fn(|| queue.dequeue()).map(|envelope| text_of(&envelope.into_parts().1)).collect();
    assert_eq!(queued, [Some("first"), Some("second")], "the accepted messages stay queued, in the order sent");
  }
}

#[test]
fn owns_recognizes_stopped_function_refs_and_rejects_foreign_dead_letters_and_dropped_system() {
  let executor = death_watch_executor();
  let other = death_watch_executor();
  let dead_letters = executor.dead_letters();

  let top_level = executor.function_ref("topLevel", |_: Option<&ActorRef>, _: Message| {});
  let parent = executor.try_spawn_user(Props::empty(), None).unwrap();
  let child_fref = executor.add_function_ref(&parent, |_: Option<&ActorRef>, _: Message| {});
  let child_actor_ref = child_fref.as_actor_ref();
  let foreign = other.function_ref("foreign", |_: Option<&ActorRef>, _: Message| {});

  assert!(executor.owns(&top_level));
  assert!(executor.owns(&child_actor_ref));
  assert!(!executor.owns(&dead_letters));
  assert!(!executor.owns(&foreign));

  executor.stop(&top_level);
  executor.remove_function_ref(&parent, &child_fref);
  assert!(executor.owns(&top_level), "stopped top-level function ref must stay owned");
  assert!(executor.owns(&child_actor_ref), "removed child function ref must stay owned");

  let from_dropped = {
    let transient = death_watch_executor();
    let fref = transient.function_ref("transient", |_: Option<&ActorRef>, _: Message| {});
    transient.stop(&fref);
    fref
  };
  assert!(!executor.owns(&from_dropped), "function ref from a dropped executor must not be owned");
}

#[test]
fn function_ref_removal_checks_the_parent_incarnation() {
  let executor = death_watch_executor();
  let stale = executor.try_spawn_user(Props::empty(), Some("owner")).unwrap();
  executor.stop(&stale);
  executor.run_until_idle();
  let parent = executor.try_spawn_user(Props::empty(), Some("owner")).unwrap();
  assert_eq!(stale.path(), parent.path());
  assert_ne!(stale, parent);
  let target = executor.add_function_ref(&parent, |_, _| {});
  let target_ref = target.as_actor_ref();

  assert!(!executor.try_remove_function_ref(&stale, &target_ref));
  assert!(catch_unwind(std_panic::AssertUnwindSafe(|| executor.remove_function_ref(&stale, &target))).is_err());
  assert!(!executor.is_actor_terminated(&target_ref));
  executor.remove_function_ref(&parent, &target);
  executor.remove_function_ref(&parent, &target);
  assert!(executor.is_actor_terminated(&target_ref));
}

mod actor_creation_configuration {
  use super::*;
  use crate::kernel::actor::dispatch_settings::MailboxDefinition;
  use crate::kernel::actor::error::ConfigurationException;
  use crate::kernel::actor::error::IllegalStateException;
  use crate::kernel::actor::setup::ActorSystemSetup;

  fn assert_no_actor_scheduled(executor: &Executor, actor_count: usize) {
    assert_eq!(executor.actor_count(), actor_count, "refusal allocated a cell");
    assert!(executor.manual.is_empty(), "refusal left a runnable mailbox");
  }

  #[test]
  fn top_level_configuration_refusal_leaves_no_name_cell_or_create() {
    let system = ActorSystem::new("TopLevelConfigurationRefusal", Arc::new(ChannelBoundary::new()));
    Executor::lend(system.executor_for_test(), |executor| {
      let name = "candidate";
      let user = executor.user_guardian();
      let actor_count = executor.actor_count();
      let props = Props::empty().with_mailbox("missing-mailbox");
      let result = executor.try_spawn_user(props, Some(name));
      assert!(!user.children_hub().is_some_and(|hub| hub.has_child_name(name)), "refusal reserved the name");
      assert_no_actor_scheduled(executor, actor_count);
      assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "{result:?}");

      let child = executor.try_spawn_user(Props::empty(), Some(name)).unwrap();
      assert!(executor.mailbox_of(&child).unwrap().has_system_messages(), "retry must queue Create");
    });
  }

  #[test]
  fn weak_configuration_refusal_does_not_insert_a_parent_entry() {
    let mut system = ActorSystem::new("WeakConfigurationRefusal", Arc::new(ChannelBoundary::new()));
    let parent = system.actor_of(Props::empty());
    Executor::lend(system.executor_for_test(), |executor| {
      assert!(!executor.has_parent_entry(&parent), "the parent has yet to process Create");
      let actor_count = executor.actor_count();

      let props = Props::empty().with_mailbox("missing-mailbox");
      let result =
        executor.try_spawn_child_from_weak(&parent, props, Some("candidate"), SupervisorStrategy::default_strategy());
      assert!(!executor.has_parent_entry(&parent), "configuration refusal registered the parent");
      assert!(executor.child_of(&parent, "candidate").is_none());
      assert_eq!(executor.actor_count(), actor_count);
      assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "{result:?}");
    });
  }

  #[test]
  fn weak_anonymous_child_returns_configuration_error_for_unknown_dispatcher() {
    assert_weak_anonymous_configuration_refusal("missing-dispatcher", |props, id| props.with_dispatcher(id));
  }

  #[test]
  fn weak_anonymous_child_returns_configuration_error_for_unknown_mailbox() {
    assert_weak_anonymous_configuration_refusal("missing-mailbox", |props, id| props.with_mailbox(id));
  }

  struct CountStarts(Arc<Mutex<usize>>);

  impl Actor for CountStarts {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
      *self.0.lock().unwrap() += 1;
      Ok(())
    }
  }

  fn assert_weak_anonymous_configuration_refusal(id: &str, configure: fn(Props, &str) -> Props) {
    let mut system = ActorSystem::new("WeakAnonymousConfigurationRefusal", Arc::new(ChannelBoundary::new()));
    let parent = system.actor_of(Props::empty());
    // Once the parent has started nothing waits to run, so a run that the
    // refusal leaves behind shows.
    system.run_until_idle();
    let weak = system.downgrade();
    let (actor_count, top_level_name_count) = Executor::lend(system.executor_for_test(), |executor| {
      let user = executor.user_guardian();
      assert!(executor.manual.is_empty());
      (executor.actor_count(), user.children().len())
    });

    let rejected_starts = Arc::new(Mutex::new(0));
    let invalid = configure(
      Props::new({
        let starts = Arc::clone(&rejected_starts);
        move || CountStarts(Arc::clone(&starts))
      }),
      id,
    );
    let spawn = |props| weak.try_spawn_child(&parent, props, None, SupervisorStrategy::default_strategy());
    // Inspect the refusal and run the valid control even if the call unwinds.
    let rejected = catch_unwind(std_panic::AssertUnwindSafe(|| spawn(invalid)));

    Executor::lend(system.executor_for_test(), |executor| {
      let user = executor.user_guardian();
      let childless = parent.children_hub().map(|hub| !hub.has_cell_children());
      assert_eq!(childless, Some(true), "refusal registered a child");
      assert!(executor.children_of(&parent).is_empty(), "refusal reserved a child name");
      assert_eq!(user.children().len(), top_level_name_count, "refusal reserved a top-level name");
      assert_no_actor_scheduled(executor, actor_count);
    });

    let accepted_starts = Arc::new(Mutex::new(0));
    let accepted = spawn(Props::new({
      let starts = Arc::clone(&accepted_starts);
      move || CountStarts(Arc::clone(&starts))
    }))
    .expect("valid anonymous creation succeeds after refusal");
    assert_eq!(accepted.path().parent(), parent.path());
    assert!(accepted.path().name().starts_with('$'));
    Executor::lend(system.executor_for_test(), |executor| {
      assert_eq!(executor.children_of(&parent).as_slice(), core::slice::from_ref(&accepted));
      assert!(!executor.manual.is_empty(), "success must schedule the parent, whose run starts the child");
    });

    system.run_until_idle();
    assert_eq!(*rejected_starts.lock().unwrap(), 0);
    assert_eq!(*accepted_starts.lock().unwrap(), 1);

    match rejected.expect("try_spawn_child must return a configuration error to its caller without panicking") {
      | Err(ActorCreationError::Configuration(error)) => assert!(error.to_string().contains(id), "{error}"),
      | other => panic!("expected a configuration error for {id}, got {other:?}"),
    }
  }

  fn system_with_dispatch_settings(settings: DispatchSettings) -> ActorSystem {
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(
      LoggersSetup::defaults().with_loggers(vec![crate::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
    );
    ActorSystem::with_setup("EmptyDispatcher", Arc::new(ChannelBoundary::new()), setup)
  }

  #[test]
  fn empty_dispatcher_missing_alias_target_is_configuration_error() {
    let mut settings = DispatchSettings::new();
    settings.alias_dispatcher("", "missing-target");
    assert_empty_dispatcher_refused_without_side_effects(settings);
  }

  #[test]
  fn empty_dispatcher_alias_cycle_is_configuration_error() {
    let mut settings = DispatchSettings::new();
    settings.alias_dispatcher("", "cycle").alias_dispatcher("cycle", "");
    assert_empty_dispatcher_refused_without_side_effects(settings);
  }

  #[test]
  fn empty_dispatcher_overlong_alias_is_configuration_error() {
    let mut settings = DispatchSettings::new();
    settings.alias_dispatcher("", "link-0");
    for index in 0..21 {
      settings.alias_dispatcher(&format!("link-{index}"), &format!("link-{}", index + 1));
    }
    settings.define_dispatcher("link-21", MailboxDefinition::bounded(3, 5));
    assert_empty_dispatcher_refused_without_side_effects(settings);
  }

  fn assert_empty_dispatcher_refused_without_side_effects(settings: DispatchSettings) {
    #[cfg(feature = "test-support")]
    use crate::kernel::actor::test_support::ActorHandle;

    let mut failures = Vec::new();
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Entry {
      SystemNamed,
      SystemTryNone,
      WeakNamed,
      WeakNone,
      ContextNamed,
      #[cfg(feature = "test-support")]
      WeakTestActor,
      #[cfg(feature = "test-support")]
      ContextTestActor,
    }
    let entries = [
      Entry::SystemNamed,
      Entry::SystemTryNone,
      Entry::WeakNamed,
      Entry::WeakNone,
      Entry::ContextNamed,
      #[cfg(feature = "test-support")]
      Entry::WeakTestActor,
      #[cfg(feature = "test-support")]
      Entry::ContextTestActor,
    ];
    for entry in entries {
      let mut system = system_with_dispatch_settings(settings.clone());
      let parent = system.actor_of(Props::empty());
      // A weak handle also takes a parent that has yet to process Create, whose
      // entry a refusal must not insert.
      if !matches!(entry, Entry::WeakNamed | Entry::WeakNone) {
        system.run_until_idle();
      }
      let snapshot = |executor: &Executor| {
        let user = executor.user_guardian();
        let with_sys_msgs = [&executor.root_guardian, executor.user_guardian(), &executor.system_guardian]
          .into_iter()
          .flat_map(|guardian| executor.collect_branch_actors(guardian))
          .filter(|actor| actor.mailbox_endpoint().is_some_and(|mailbox| mailbox.has_system_messages()))
          .count();
        (
          user.children().len(),
          executor.has_parent_entry(&parent),
          executor.children_of(&parent).len(),
          executor.actor_count(),
          executor.manual.is_empty(),
          with_sys_msgs,
        )
      };
      let before = Executor::lend(system.executor_for_test(), snapshot);
      let weak = system.downgrade();
      #[cfg(feature = "test-support")]
      let handle = ActorHandle::new();
      let starts = Arc::new(Mutex::new(0));
      let props = Props::new({
        let starts = Arc::clone(&starts);
        move || CountStarts(Arc::clone(&starts))
      })
      .with_dispatcher("");
      let strategy = SupervisorStrategy::default_strategy();
      let outcome = catch_unwind(std_panic::AssertUnwindSafe(|| match entry {
        | Entry::SystemNamed => system.actor_of_named(props, "candidate"),
        | Entry::SystemTryNone => system.try_actor_of(props, None),
        | Entry::WeakNamed => weak.try_spawn_child(&parent, props, Some("candidate"), strategy),
        | Entry::WeakNone => weak.try_spawn_child(&parent, props, None, strategy),
        | Entry::ContextNamed => Executor::lend(system.executor_for_test(), |executor| {
          let mut stack = BehaviorStack::new();
          let mut local = CellLocalState::unlimited();
          ActorContext::new(&parent, parent.clone(), executor, &mut stack, &mut local).actor_of(props, "candidate")
        }),
        #[cfg(feature = "test-support")]
        | Entry::WeakTestActor => weak.try_spawn_test_actor(Some(&parent), props, Some("candidate"), handle.clone()),
        #[cfg(feature = "test-support")]
        | Entry::ContextTestActor => Executor::lend(system.executor_for_test(), |executor| {
          let mut stack = BehaviorStack::new();
          let mut local = CellLocalState::unlimited();
          ActorContext::new(&parent, parent.clone(), executor, &mut stack, &mut local).try_spawn_test_actor(
            Some(&parent),
            props,
            Some("candidate"),
            handle.clone(),
          )
        }),
      }));
      let after = Executor::lend(system.executor_for_test(), snapshot);
      if !matches!(outcome, Ok(Err(ActorCreationError::Configuration(_)))) {
        failures.push(format!("{entry:?}: wanted Configuration, got {outcome:?}"));
      }
      if before != after {
        failures.push(format!("{entry:?}: refusal changed the executor state from {before:?} to {after:?}"));
      }
      system.run_until_idle();
      if *starts.lock().unwrap() != 0 {
        failures.push(format!("{entry:?}: refused actor ran pre_start"));
      }
      #[cfg(feature = "test-support")]
      if handle.dispatcher_kind().is_some() || handle.has_started() {
        failures.push(format!("{entry:?}: refusal updated the test handle"));
      }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
  }

  #[test]
  fn omitted_and_empty_dispatcher_take_stash_from_default_dispatcher_and_mailbox_capacity_from_default_mailbox() {
    let limit = CapacityLimit::from_count;
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher(DEFAULT_DISPATCHER_ID, MailboxDefinition::bounded(11, 13));
    let mut with_default_mailbox = settings.clone();
    with_default_mailbox.define_mailbox("pekko.actor.default-mailbox", MailboxDefinition::bounded(30, 40));
    for (settings, omitted) in
      [(settings, (CapacityLimit::Unlimited, limit(13))), (with_default_mailbox, (limit(30), limit(13)))]
    {
      let mut system = system_with_dispatch_settings(settings);
      for (props, expected) in [
        (Props::empty(), omitted),
        (Props::empty().with_dispatcher(""), omitted),
        (Props::empty().with_dispatcher(DEFAULT_DISPATCHER_ID), (limit(11), limit(13))),
      ] {
        let actor = system.try_actor_of(props, None).unwrap();
        Executor::lend(system.executor_for_test(), |executor| {
          assert_eq!(executor.capacities_of(&actor), expected);
        });
      }
      Executor::lend(system.executor_for_test(), |executor| {
        let listener = executor.resolve_actor_ref(&executor.root.with_child("system").with_child("deadLetterListener"));
        assert_eq!(executor.capacities_of(&listener), (CapacityLimit::Unlimited, CapacityLimit::Unlimited));
      });
    }
  }

  #[test]
  fn default_dispatcher_mailbox_kind_applies_to_an_explicit_default_dispatcher_but_not_to_the_dead_letter_listener() {
    let mut settings = DispatchSettings::new();
    settings
      .set_dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, MailboxKind::BoundedControlAware)
      .set_mailbox_kind(DEFAULT_MAILBOX_ID, MailboxKind::BoundedDeque);
    let mut system = system_with_dispatch_settings(settings);
    let actor = system.try_actor_of(Props::empty().with_dispatcher(DEFAULT_DISPATCHER_ID), None).unwrap();
    Executor::lend(system.executor_for_test(), |executor| {
      // A bounded kind on an unlimited recipe takes the default bound, so
      // the capacity shows which kind built the mailbox.
      assert_eq!(
        executor.capacities_of(&actor),
        (CapacityLimit::from_count(DEFAULT_BOUNDED_MAILBOX_CAPACITY), CapacityLimit::Unlimited)
      );
      let listener = executor.resolve_actor_ref(&executor.root.with_child("system").with_child("deadLetterListener"));
      assert!(
        executor.mailbox_of(&listener).and_then(|mailbox| mailbox.with_cell(|_| ())).is_some(),
        "the listener has no cell to read"
      );
      assert_eq!(executor.capacities_of(&listener), (CapacityLimit::Unlimited, CapacityLimit::Unlimited));
    });
  }

  #[test]
  fn empty_dispatcher_valid_alias_preserves_capacities_over_default() {
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("actual", MailboxDefinition::bounded(3, 5)).alias_dispatcher("", "actual");
    assert_valid_empty_dispatcher_capacities(settings);
  }

  #[test]
  fn empty_dispatcher_valid_definition_preserves_capacities_over_default() {
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("", MailboxDefinition::bounded(3, 5));
    assert_valid_empty_dispatcher_capacities(settings);
  }

  fn assert_valid_empty_dispatcher_capacities(mut settings: DispatchSettings) {
    let limit = CapacityLimit::from_count;
    let unlimited = CapacityLimit::Unlimited;
    settings
      .define_dispatcher(DEFAULT_DISPATCHER_ID, MailboxDefinition::bounded(11, 13))
      .define_mailbox("registered", MailboxDefinition::new(None, Some(limit(7))));
    let mut system = system_with_dispatch_settings(settings);
    for (props, expected) in [
      (Props::empty(), (unlimited, limit(13))),
      (Props::empty().with_dispatcher(DEFAULT_DISPATCHER_ID), (limit(11), limit(13))),
      (Props::empty().with_dispatcher(""), (limit(3), limit(5))),
      (Props::empty().with_dispatcher("").with_mailbox("registered"), (unlimited, limit(7))),
      (Props::empty().with_dispatcher("").with_mailbox(""), (limit(3), limit(5))),
    ] {
      let actor = system.try_actor_of(props, None).expect("valid empty key takes precedence over the default");
      Executor::lend(system.executor_for_test(), |executor| {
        assert_eq!(executor.capacities_of(&actor), expected);
      });
    }
  }

  #[test]
  fn invalid_name_duplicate_name_and_stopped_parent_precede_broken_empty_alias() {
    let mut settings = DispatchSettings::new();
    settings.alias_dispatcher("", "missing-target");
    let mut system = system_with_dispatch_settings(settings);
    let existing = system.actor_of_named(Props::empty(), "occupied").unwrap();
    let parent = system.resolve_actor_ref(&existing.path().parent());
    let weak = system.downgrade();
    let invalid = Props::empty().with_dispatcher("");
    assert_eq!(
      system.actor_of_named(invalid.clone(), ""),
      Err(ActorCreationError::InvalidName(InvalidActorNameException::empty_name())),
    );
    assert_eq!(
      weak.try_spawn_child(&parent, invalid.clone(), Some("occupied"), SupervisorStrategy::default_strategy()),
      Err(ActorCreationError::InvalidName(InvalidActorNameException::name_taken("occupied"))),
    );
    system.run_until_idle();
    system.stop(&existing);
    system.run_until_idle();
    assert_eq!(
      weak.try_spawn_child(&existing, invalid, None, SupervisorStrategy::default_strategy()),
      Err(ActorCreationError::IllegalState(IllegalStateException::terminating())),
    );
  }

  #[test]
  fn weak_try_spawn_child_on_stopped_parent_returns_illegal_state_for_named_and_unnamed() {
    let mut system = ActorSystem::new("StoppedParentWeakSpawn", Arc::new(ChannelBoundary::new()));
    let parent = system.actor_of(Props::empty());
    system.run_until_idle();
    system.stop(&parent);
    system.run_until_idle();

    let weak = system.downgrade();
    for name in [Some("child"), None] {
      let error = weak
        .try_spawn_child(&parent, Props::empty(), name, SupervisorStrategy::default_strategy())
        .expect_err("stopped parent must refuse child creation");
      assert_eq!(error, ActorCreationError::IllegalState(IllegalStateException::terminating()));
      assert!(error.is::<IllegalStateException>());
      assert!(!error.is::<InvalidActorNameException>());
      assert!(!error.is::<ConfigurationException>());
      assert_eq!(error.to_string(), "cannot create children while terminating or terminated");
    }
  }

  fn router_with_dispatcher(head: Option<&str>) -> Props {
    use crate::kernel::routing::router_config::PoolKind;
    use crate::kernel::routing::router_config::RouterConfig;

    Props::empty().with_router({
      let mut config = RouterConfig::new(PoolKind::RoundRobin, 1);
      config.router_dispatcher = head.map(str::to_string);
      config
    })
  }

  fn broken_empty_router_aliases() -> [(&'static str, DispatchSettings); 3] {
    let mut missing = DispatchSettings::new();
    missing.alias_dispatcher("", "missing-target");
    let mut cyclic = DispatchSettings::new();
    cyclic.alias_dispatcher("", "cycle").alias_dispatcher("cycle", "");
    let mut overlong = DispatchSettings::new();
    overlong.alias_dispatcher("", "link-0");
    for index in 0..21 {
      overlong.alias_dispatcher(&format!("link-{index}"), &format!("link-{}", index + 1));
    }
    overlong.define_dispatcher("link-21", MailboxDefinition::bounded(3, 5));
    [("missing target", missing), ("cycle", cyclic), ("overlong chain", overlong)]
  }

  #[test]
  fn system_router_head_refuses_broken_empty_aliases_before_registration() {
    let mut panics = Vec::new();
    for (alias, settings) in broken_empty_router_aliases() {
      let mut system = system_with_dispatch_settings(settings);
      let name = "router";
      // A default system already holds its dead letter listener actor and
      // the guardians' child tables; the refusal must add neither.
      let (actors_before, parents_before) =
        Executor::lend(system.executor_for_test(), |executor| (executor.actor_count(), executor.parent_entry_count()));
      let refused =
        catch_unwind(std_panic::AssertUnwindSafe(|| system.actor_of_named(router_with_dispatcher(Some("")), name)));
      Executor::lend(system.executor_for_test(), |executor| {
        let user = executor.user_guardian();
        assert!(!user.children_hub().is_some_and(|hub| hub.has_child_name(name)), "{alias}: refusal reserved the name");
        assert_eq!(executor.parent_entry_count(), parents_before, "{alias}: refusal registered a parent");
        assert_no_actor_scheduled(executor, actors_before);
      });
      assert!(system.actor_of_named(router_with_dispatcher(None), name).is_ok(), "{alias}: valid same-name retry");
      match refused {
        | Ok(Err(ActorCreationError::Configuration(_))) => {},
        | Ok(other) => panic!("{alias}: expected Configuration, got {other:?}"),
        | Err(_) => panics.push(alias),
      }
    }
    assert!(panics.is_empty(), "wanted Configuration, actor_of_named panicked for {panics:?}");
  }

  fn router_capacity_settings() -> DispatchSettings {
    let mut settings = DispatchSettings::new();
    settings
      .define_dispatcher("head", MailboxDefinition::bounded(3, 5))
      .define_dispatcher("routee", MailboxDefinition::bounded(7, 9))
      .define_dispatcher(DEFAULT_DISPATCHER_ID, MailboxDefinition::bounded(11, 13))
      .define_mailbox("routee-mailbox", MailboxDefinition::bounded(17, 19));
    settings
  }

  fn assert_explicit_pool_capacities(executor: &Executor, router: &ActorRef) {
    let expected = (CapacityLimit::from_count(17), CapacityLimit::from_count(19));
    assert_eq!(executor.capacities_of(router), expected, "router head");
    let routees = executor.children_of(router);
    assert_eq!(routees.len(), 1);
    assert_eq!(executor.capacities_of(&routees[0]), expected, "pool routee");
  }

  #[test]
  fn system_pool_uses_explicit_mailbox_with_valid_empty_head_alias() {
    let mut settings = router_capacity_settings();
    settings.alias_dispatcher("", "head");
    let mut system = system_with_dispatch_settings(settings);
    let router = system
      .actor_of_named(
        router_with_dispatcher(Some("")).with_dispatcher("routee").with_mailbox("routee-mailbox"),
        "router",
      )
      .expect("valid empty head alias takes precedence over the default");
    system.run_until_idle();
    Executor::lend(system.executor_for_test(), |executor| {
      assert_explicit_pool_capacities(executor, &router);
    });
  }

  #[test]
  fn system_router_head_preserves_capacity_controls() {
    let mut settings = router_capacity_settings();
    let limit = CapacityLimit::from_count;
    // An unregistered "" head is accepted under the port's empty-name
    // contract; the original refuses it (`hasDispatcher("")` raises
    // `ConfigException.BadPath`).
    let mut with_default_mailbox = settings.clone();
    with_default_mailbox.define_mailbox("pekko.actor.default-mailbox", MailboxDefinition::bounded(30, 40));
    for (settings, empty_head) in
      [(settings.clone(), (CapacityLimit::Unlimited, limit(13))), (with_default_mailbox, (limit(30), limit(13)))]
    {
      for (head, expected) in [
        (Some(""), empty_head),
        (None, (limit(11), limit(13))),
        (Some(DEFAULT_DISPATCHER_ID), (limit(11), limit(13))),
        (Some("head"), (limit(3), limit(5))),
      ] {
        let mut system = system_with_dispatch_settings(settings.clone());
        let router = system.try_actor_of(router_with_dispatcher(head), None).unwrap();
        Executor::lend(system.executor_for_test(), |executor| assert_eq!(executor.capacities_of(&router), expected));
      }
    }
    settings.alias_dispatcher("", "head");
    let mut system = system_with_dispatch_settings(settings);
    let router = system.try_actor_of(router_with_dispatcher(Some("")), None).unwrap();
    Executor::lend(system.executor_for_test(), |executor| {
      assert_eq!(executor.capacities_of(&router), (limit(3), limit(5)));
    });
  }

  #[test]
  fn context_router_head_refuses_broken_empty_aliases_and_uses_valid_empty_alias_capacities() {
    for (alias, mut settings) in broken_empty_router_aliases() {
      settings.define_dispatcher("routee", MailboxDefinition::bounded(7, 9));
      let mut system = system_with_dispatch_settings(settings);
      let parent = system.actor_of(Props::empty());
      system.run_until_idle();
      Executor::lend(system.executor_for_test(), |executor| {
        let mut stack = BehaviorStack::new();
        let mut local = CellLocalState::unlimited();
        let mut context = ActorContext::new(&parent, parent.clone(), executor, &mut stack, &mut local);
        let refused = context.actor_of(router_with_dispatcher(Some("")).with_dispatcher("routee"), "router");
        assert!(
          matches!(refused, Err(ActorCreationError::Configuration(_))),
          "{alias}: context head should refuse the broken empty alias, got {refused:?}"
        );
        assert!(context.child("router").is_none(), "{alias}: refusal must not reserve the child name");
        assert!(
          context.actor_of(router_with_dispatcher(None).with_dispatcher("routee"), "router").is_ok(),
          "{alias}: valid same-name retry must succeed"
        );
      });
    }

    let mut settings = router_capacity_settings();
    settings.alias_dispatcher("", "head");
    let mut system = system_with_dispatch_settings(settings);
    let parent = system.actor_of(Props::empty().with_dispatcher("head"));
    system.run_until_idle();
    Executor::lend(system.executor_for_test(), |executor| {
      let mut stack = BehaviorStack::new();
      let mut local = CellLocalState::unlimited();
      let router = ActorContext::new(&parent, parent.clone(), executor, &mut stack, &mut local)
        .actor_of(router_with_dispatcher(Some("")).with_dispatcher("routee").with_mailbox("routee-mailbox"), "router")
        .expect("valid empty head alias takes precedence over the default");
      assert_explicit_pool_capacities(executor, &router);
    });
  }

  #[test]
  fn router_routee_keeps_refusing_broken_empty_aliases() {
    for (alias, settings) in broken_empty_router_aliases() {
      let mut system = system_with_dispatch_settings(settings);
      let props = router_with_dispatcher(None).with_dispatcher("");
      assert!(
        matches!(system.actor_of_named(props.clone(), "router"), Err(ActorCreationError::Configuration(_))),
        "{alias}: system routee should refuse the broken alias"
      );
      let parent = system.actor_of(Props::empty());
      system.run_until_idle();
      Executor::lend(system.executor_for_test(), |executor| {
        let mut stack = BehaviorStack::new();
        let mut local = CellLocalState::unlimited();
        let result =
          ActorContext::new(&parent, parent.clone(), executor, &mut stack, &mut local).actor_of(props, "router");
        assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "{alias}: {result:?}");
      });
    }
  }

  #[test]
  fn bad_system_router_head_does_not_override_name_or_stop_errors() {
    let [(_, settings), ..] = broken_empty_router_aliases();
    let mut system = system_with_dispatch_settings(settings);
    system.actor_of_named(Props::empty(), "occupied").unwrap();
    let router = router_with_dispatcher(Some(""));
    assert_eq!(
      system.actor_of_named(router.clone(), ""),
      Err(ActorCreationError::InvalidName(InvalidActorNameException::empty_name())),
    );
    assert_eq!(
      system.actor_of_named(router.clone(), "occupied"),
      Err(ActorCreationError::InvalidName(InvalidActorNameException::name_taken("occupied"))),
    );
    system.terminate();
    assert_eq!(
      system.actor_of_named(router, "free"),
      Err(ActorCreationError::IllegalState(IllegalStateException::terminating())),
    );
  }

  #[cfg(feature = "test-support")]
  #[test]
  fn valid_empty_alias_test_actor_preserves_kind_and_capacities() {
    use crate::kernel::actor::test_support::ActorHandle;

    let mut settings = router_capacity_settings();
    settings.alias_dispatcher("", "head");
    let mut system = system_with_dispatch_settings(settings);
    let parent = system.actor_of(Props::empty().with_dispatcher("head"));
    system.run_until_idle();
    let handle = ActorHandle::new();
    let actor = system
      .downgrade()
      .try_spawn_test_actor(Some(&parent), Props::empty().with_dispatcher(""), Some("child"), handle.clone())
      .unwrap();
    assert_eq!(handle.dispatcher_kind(), Some(DispatcherKind::Default));
    Executor::lend(system.executor_for_test(), |executor| {
      assert_eq!(executor.capacities_of(&actor), (CapacityLimit::from_count(3), CapacityLimit::from_count(5)));
    });
    system.run_until_idle();
    assert!(handle.has_started());
  }

  #[test]
  fn context_configuration_refusal_leaves_no_child_or_create_and_retry_inherits_strategy() {
    let mut system = ActorSystem::new("ContextConfigurationRefusal", Arc::new(ChannelBoundary::new()));
    let parent = system.actor_of(Props::empty());
    system.run_until_idle();
    Executor::lend(system.executor_for_test(), |executor| {
      let name = "candidate";
      let actor_count = executor.actor_count();
      let mut stack = BehaviorStack::new();
      let mut local = CellLocalState::unlimited();
      let props = Props::empty().with_dispatcher("missing-dispatcher");
      let result = ActorContext::new(&parent, parent.clone(), executor, &mut stack, &mut local).actor_of(props, name);
      assert!(executor.child_of(&parent, name).is_none(), "configuration refusal registered a child");
      assert_no_actor_scheduled(executor, actor_count);
      assert!(result.is_err(), "{result:?}");

      let child = ActorContext::new(&parent, parent.clone(), executor, &mut stack, &mut local)
        .actor_of(Props::empty(), name)
        .unwrap();
      let hub = parent.children_hub().expect("parent hub");
      assert_eq!(hub.children(), slice::from_ref(&child));
      assert_eq!(
        hub.child_spawn_strategy_is_none_for_test(&child),
        Some(true),
        "retry must inherit the current parent strategy"
      );
      assert!(executor.mailbox_of(&child).unwrap().has_system_messages(), "retry must queue Create");
    });
  }

  #[test]
  fn mailbox_and_stash_capacity_priority_survives_configuration_validation() {
    let mut settings = DispatchSettings::new();
    let unlimited = CapacityLimit::Unlimited;
    let limit = CapacityLimit::from_count;
    settings
      .define_dispatcher("configured", MailboxDefinition::bounded(3, 5))
      .alias_dispatcher("via-alias", "configured")
      .define_mailbox("with-stash", MailboxDefinition::new(None, Some(limit(7))))
      .define_mailbox("with-mailbox", MailboxDefinition::new(Some(limit(2)), None))
      .define_mailbox("unlimited", MailboxDefinition::new(Some(unlimited), Some(unlimited)));

    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("CapacityPriority", Arc::new(ChannelBoundary::new()), setup);
    for (mailbox, expected) in [
      (None, (limit(3), limit(5))),
      (Some("with-stash"), (unlimited, limit(7))),
      (Some("with-mailbox"), (limit(2), limit(5))),
      (Some("unlimited"), (unlimited, unlimited)),
      (Some(""), (limit(3), limit(5))),
    ] {
      let mut props = Props::empty().with_dispatcher("via-alias");
      if let Some(mailbox) = mailbox {
        props = props.with_mailbox(mailbox);
      }
      let actor = system.actor_of(props);
      Executor::lend(system.executor_for_test(), |executor| {
        assert_eq!(executor.capacities_of(&actor), expected, "{mailbox:?}");
      });
    }
  }

  #[test]
  fn executor_default_mailbox_capacity_fallback_and_dispatcher_priority() {
    use crate::kernel::actor::dispatch_settings::DEFAULT_MAILBOX_ID;

    let mut settings = DispatchSettings::new();
    let limit = CapacityLimit::from_count;
    settings
      .define_dispatcher("with-stash", MailboxDefinition::new(None, Some(limit(20))))
      .define_dispatcher("without-stash", MailboxDefinition::new(None, None))
      .define_mailbox("custom-no-stash", MailboxDefinition::new(Some(limit(2)), None))
      .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(30, 40));

    let mut system = system_with_dispatch_settings(settings);
    for (props, expected) in [
      (Props::empty(), (limit(30), limit(40))),
      (Props::empty().with_dispatcher(""), (limit(30), limit(40))),
      (Props::empty().with_mailbox(""), (limit(30), limit(40))),
      (Props::empty().with_dispatcher("with-stash").with_mailbox(DEFAULT_MAILBOX_ID), (limit(30), limit(20))),
      (Props::empty().with_dispatcher("without-stash").with_mailbox(DEFAULT_MAILBOX_ID), (limit(30), limit(40))),
      (Props::empty().with_dispatcher("with-stash").with_mailbox("custom-no-stash"), (limit(2), limit(20))),
      (Props::empty().with_dispatcher("without-stash").with_mailbox("custom-no-stash"), (limit(2), limit(40))),
    ] {
      let actor = system.try_actor_of(props, None).unwrap();
      Executor::lend(system.executor_for_test(), |executor| {
        assert_eq!(executor.capacities_of(&actor), expected);
      });
    }
    Executor::lend(system.executor_for_test(), |executor| {
      let listener = executor.resolve_actor_ref(&executor.root.with_child("system").with_child("deadLetterListener"));
      let capacities = executor
        .mailbox_of(&listener)
        .and_then(|mailbox| mailbox.with_cell(ActorCell::capacities))
        .expect("dead-letter listener cell");
      assert_eq!(capacities, (CapacityLimit::Unlimited, CapacityLimit::Unlimited));
    });
  }
}

mod issue_444_stop_closed_child {
  use super::run_popped_task;
  use crate::kernel::actor::supervision::ActorError;
  use crate::kernel::dispatch::calling_thread::ManualExecutor;
  use std::format;
  use std::string::String;
  use std::sync::Mutex;
  use std::vec::Vec;

  use crate::kernel::actor::actor_path::ActorPath;
  use crate::kernel::actor::actor_ref::ActorRef;
  use crate::kernel::actor::actor_system::ActorSystem;
  use crate::kernel::actor::dead_letter::AllDeadLetters;
  use crate::kernel::actor::dead_letter::DeadLetter;
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
  use crate::kernel::actor::supervision::SupervisorStrategy;
  use crate::kernel::actor::Actor;
  use crate::kernel::actor::ActorContext;
  use crate::kernel::actor::Props;
  use crate::kernel::dispatch::calling_thread::ManualTask;
  use crate::kernel::dispatch::SystemMessage;
  use crate::kernel::event::EventClass;
  use crate::kernel::executor::Executor;
  use crate::kernel::message::Message;
  use crate::kernel::sync::Arc;
  use crate::kernel::tests::ChannelBoundary;

  struct Sink;

  impl Actor for Sink {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  struct StopTarget(ActorRef);

  struct StopTargetActor;

  impl Actor for StopTargetActor {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(StopTarget(target)) = message.downcast_ref::<StopTarget>() {
        context.stop(target);
      };
      Ok(())
    }
  }

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum DeadLetterEntry {
    SuppressedTerminate { sender: ActorRef, recipient: ActorRef },
    Other(String),
  }

  struct DeadLetterCollectors {
    dead_letters: Arc<Mutex<Vec<String>>>,
    suppressed: Arc<Mutex<Vec<DeadLetterEntry>>>,
    all: Arc<Mutex<Vec<DeadLetterEntry>>>,
  }

  impl DeadLetterCollectors {
    fn subscribe(system: &mut ActorSystem) -> Self {
      let dead_letters = Arc::new(Mutex::new(Vec::new()));
      let suppressed = Arc::new(Mutex::new(Vec::new()));
      let all = Arc::new(Mutex::new(Vec::new()));

      let dl_sink = Arc::clone(&dead_letters);
      let dl_ref = system.function_ref("issue444-dead-letters", move |_: Option<&ActorRef>, message: Message| {
        dl_sink.lock().unwrap().push(format!("{message:?}"));
      });
      system.event_stream().subscribe(Some(dl_ref), EventClass::of::<DeadLetter>());

      let sup_sink = Arc::clone(&suppressed);
      let sup_ref = system.function_ref("issue444-suppressed", move |_: Option<&ActorRef>, message: Message| {
        sup_sink.lock().unwrap().push(classify_suppressed(&message));
      });
      system.event_stream().subscribe(Some(sup_ref), EventClass::of::<SuppressedDeadLetter>());

      let all_sink = Arc::clone(&all);
      let all_ref = system.function_ref("issue444-all-dead-letters", move |_: Option<&ActorRef>, message: Message| {
        all_sink.lock().unwrap().push(classify_suppressed(&message));
      });
      system.event_stream().subscribe(Some(all_ref), EventClass::of::<AllDeadLetters>());

      Self { dead_letters, suppressed, all }
    }

    fn dead_letters(&self) -> Vec<String> {
      self.dead_letters.lock().unwrap().clone()
    }

    fn suppressed(&self) -> Vec<DeadLetterEntry> {
      self.suppressed.lock().unwrap().clone()
    }

    fn all(&self) -> Vec<DeadLetterEntry> {
      self.all.lock().unwrap().clone()
    }
  }

  fn classify_suppressed(message: &Message) -> DeadLetterEntry {
    match message.downcast_ref::<SuppressedDeadLetter>() {
      | Some(letter) if matches!(letter.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Terminate)) => {
        DeadLetterEntry::SuppressedTerminate { sender: letter.sender().clone(), recipient: letter.recipient().clone() }
      },
      | _ => DeadLetterEntry::Other(format!("{message:?}")),
    }
  }

  fn spawn_child(system: &ActorSystem, parent: &ActorRef, name: &str) -> ActorRef {
    Executor::lend(system.executor_for_test(), |executor| {
      executor.spawn_child(parent, Props::new(|| Sink), Some(name), SupervisorStrategy::default_strategy())
    })
  }

  // R1: Resending `system.stop` to a terminated actor publishes one
  // `SuppressedDeadLetter(Terminate, sender = actor, recipient = dead_letters)`
  // and no plain `DeadLetter`.
  #[test]
  fn r1_system_stop_on_terminated_actor_publishes_suppressed_terminate() {
    let mut system = ActorSystem::new("Issue444R1", Arc::new(ChannelBoundary::new()));
    let actor = system.actor_of(Props::new(|| Sink));
    system.run_until_idle();

    system.stop(&actor);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&actor));

    let collectors = DeadLetterCollectors::subscribe(&mut system);
    system.stop(&actor);
    system.run_until_idle();

    let expected = DeadLetterEntry::SuppressedTerminate { sender: actor, recipient: system.dead_letters() };
    assert!(collectors.dead_letters().is_empty(), "DeadLetter must be empty: {:?}", collectors.dead_letters());
    assert_eq!(collectors.suppressed(), core::slice::from_ref(&expected));
    assert_eq!(collectors.all(), core::slice::from_ref(&expected));
  }

  // R2: Resending `context.stop` from a parent to a terminated child publishes
  // one `SuppressedDeadLetter(Terminate, sender = child, recipient = dead_letters)`
  // and no plain `DeadLetter`.
  #[test]
  fn r2_context_stop_on_terminated_child_publishes_suppressed_terminate() {
    let mut system = ActorSystem::new("Issue444R2", Arc::new(ChannelBoundary::new()));
    let parent = system.actor_of(Props::new(|| StopTargetActor));
    system.run_until_idle();
    let child = spawn_child(&system, &parent, "c");
    system.run_until_idle();

    system.stop(&child);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&child));

    let collectors = DeadLetterCollectors::subscribe(&mut system);
    parent.tell(StopTarget(child.clone()), system.dead_letters());
    system.run_until_idle();

    let expected = DeadLetterEntry::SuppressedTerminate { sender: child, recipient: system.dead_letters() };
    assert!(collectors.dead_letters().is_empty(), "DeadLetter must be empty: {:?}", collectors.dead_letters());
    assert_eq!(collectors.suppressed(), core::slice::from_ref(&expected));
    assert_eq!(collectors.all(), core::slice::from_ref(&expected));
  }

  // R3: `q > k > kk > kkk` — when `k` has finished terminating (closed mailbox
  // and removed from `actors`) while `q` has two `Terminate` messages queued
  // ahead of `ChildTerminated(k)`, `q` resends `stop(k)` twice and publishes
  // two `SuppressedDeadLetter(Terminate, sender = k, recipient = dead_letters)`.
  #[test]
  fn r3_parent_resending_terminate_twice_to_closed_child_publishes_two_suppressed_terminates() {
    let mut system = ActorSystem::new("Issue444R3", Arc::new(ChannelBoundary::new()));
    let q = system.actor_of(Props::new(|| Sink));
    system.run_until_idle();
    let k = spawn_child(&system, &q, "k");
    let kk = spawn_child(&system, &k, "kk");
    let kkk = spawn_child(&system, &kk, "kkk");
    system.run_until_idle();

    let collectors = DeadLetterCollectors::subscribe(&mut system);

    {
      let executor = system.executor_for_test();
      let q_mailbox = executor.mailbox_of(&q).expect("q is active");

      executor.stop(&k);
      executor.stop(&q);
      executor.stop(&q);

      let mut deferred_q = None;
      while let Some(task) = ManualExecutor::pop(&executor.manual) {
        if matches!(&*task.0, ManualTask::Run(run) if run.is_for(&q_mailbox)) {
          assert!(deferred_q.is_none(), "q should only be scheduled once while deferred");
          deferred_q = Some(task);
        } else {
          run_popped_task(executor, task);
        }
      }

      assert!(!executor.has_entry(&k), "k has finished terminating and left the actor table");
      assert!(k.mailbox_is_closed(), "k's mailbox is closed");
      assert!(
        executor.children_of(&q).contains(&k),
        "q still holds k in its child table before processing ChildTerminated(k)"
      );

      let q_run = deferred_q.expect("q's scheduled run was deferred");
      run_popped_task(executor, q_run);
      executor.run_until_idle();
    }

    for actor in [&q, &k, &kk, &kkk] {
      assert!(system.is_actor_terminated(actor), "{actor:?} should be terminated");
    }
    let expected = DeadLetterEntry::SuppressedTerminate { sender: k, recipient: system.dead_letters() };
    assert!(collectors.dead_letters().is_empty(), "DeadLetter must be empty: {:?}", collectors.dead_letters());
    assert_eq!(collectors.suppressed(), [expected.clone(), expected.clone()]);
    assert_eq!(collectors.all(), [expected.clone(), expected]);
  }

  // R4: First `system.stop` on a live actor publishes no dead letters.
  #[test]
  fn r4_first_stop_of_live_actor_publishes_no_dead_letters() {
    let mut system = ActorSystem::new("Issue444R4", Arc::new(ChannelBoundary::new()));
    let actor = system.actor_of(Props::new(|| Sink));
    system.run_until_idle();

    let collectors = DeadLetterCollectors::subscribe(&mut system);
    system.stop(&actor);
    system.run_until_idle();

    assert!(system.is_actor_terminated(&actor));
    assert!(collectors.dead_letters().is_empty());
    assert!(collectors.suppressed().is_empty());
    assert!(collectors.all().is_empty());
  }

  // R5: Boundary guard — stopping a foreign terminated actor (from a live or
  // dropped system), the user guardian, dead letters, or a stopped function ref
  // publishes no dead letters on the local system.
  #[test]
  fn r5_stop_on_foreign_actor_guardian_dead_letters_and_stopped_function_ref_publishes_no_dead_letters() {
    let mut system = ActorSystem::new("Issue444R5Local", Arc::new(ChannelBoundary::new()));
    let mut other_system = ActorSystem::new("Issue444R5Foreign", Arc::new(ChannelBoundary::new()));
    let foreign_live_sys = other_system.actor_of(Props::new(|| Sink));
    other_system.run_until_idle();
    other_system.stop(&foreign_live_sys);
    other_system.run_until_idle();
    assert!(other_system.is_actor_terminated(&foreign_live_sys));

    let foreign_dropped_sys = {
      let mut transient = ActorSystem::new("Issue444R5Dropped", Arc::new(ChannelBoundary::new()));
      let actor = transient.actor_of(Props::new(|| Sink));
      transient.run_until_idle();
      transient.stop(&actor);
      transient.run_until_idle();
      assert!(transient.is_actor_terminated(&actor));
      actor
    };

    let user_guardian =
      system.resolve_actor_ref(&ActorPath::from_string("fraktor://Issue444R5Local").expect("root").with_child("user"));
    let dead_letters = system.dead_letters();
    let stopped_fn = system.function_ref("issue444-stopped-fn", |_: Option<&ActorRef>, _: Message| {});
    system.stop(&stopped_fn);
    system.run_until_idle();

    let collectors = DeadLetterCollectors::subscribe(&mut system);
    system.stop(&foreign_live_sys);
    system.stop(&foreign_dropped_sys);
    system.stop(&user_guardian);
    system.stop(&dead_letters);
    system.stop(&stopped_fn);
    system.run_until_idle();

    assert!(collectors.dead_letters().is_empty());
    assert!(collectors.suppressed().is_empty());
    assert!(collectors.all().is_empty());
  }
}

mod stage4c2_tests {
  use super::*;
  use crate::kernel::{
    actor::actor_path::RootActorPath,
    executor::{ActorTree, SharedTables},
    sync::Weak,
  };
  use fraktor_actor_kernel_domain::actor::Address;

  fn assert_send_sync<T: Send + Sync>() {}

  fn stage4c2_executor() -> Executor {
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "Stage4c2")));
    Executor::new(root, Arc::new(ChannelBoundary::new()))
  }

  #[test]
  fn shared_tables_and_actor_tree_are_send_and_sync() {
    assert_send_sync::<SharedTables>();
    assert_send_sync::<ActorTree>();
  }

  #[test]
  fn user_guardian_hook_includes_a_sibling_whose_cell_is_checked_out() {
    let executor = stage4c2_executor();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let hook_calls = Arc::clone(&calls);
    executor.set_guardian_strategy(SupervisorStrategy::default_strategy().with_child_terminated(
      move |_, child, siblings| {
        hook_calls.lock().unwrap().push((child.clone(), siblings.to_vec()));
      },
    ));
    let child = executor.try_spawn_user(Props::empty(), Some("child")).unwrap();
    let sibling = executor.try_spawn_user(Props::empty(), Some("sibling")).unwrap();
    executor.run_until_idle();

    let mailbox = executor.mailbox_of(&sibling).unwrap();
    // A run takes the cell out of the mailbox this way (`MailboxRun::run`).
    let AcquireCell::Acquired(cell) = mailbox.acquire_cell_for_run() else {
      panic!("the sibling is registered and has a cell");
    };
    assert!(!mailbox.has_cell());

    executor.stop(&child);
    executor.run_until_idle();
    assert!(mailbox.release_cell(cell).is_none());

    assert_eq!(calls.lock().unwrap().as_slice(), &[(child, vec![sibling])]);
  }

  #[test]
  fn actor_tree_separates_cell_children_from_function_refs_and_allows_concurrent_reads() {
    let executor = stage4c2_executor();
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    executor.run_until_idle();

    let cell_a = executor.spawn_named_child(&parent, Props::empty(), "alpha").unwrap();
    let cell_b = executor.spawn_named_child(&parent, Props::empty(), "beta").unwrap();
    let fn_ref = executor.add_function_ref(&parent, |_, _| {});
    let fn_name = fn_ref.path().name().to_string();

    assert_eq!(parent.children(), vec![cell_a.clone(), cell_b.clone()]);
    assert_eq!(parent.child_by_name("alpha"), Some(cell_a.clone()));
    assert_eq!(parent.child_by_name("beta"), Some(cell_b.clone()));
    assert_eq!(parent.child_by_name(&fn_name), None);
    assert_eq!(
      parent.get_single_child("alpha", crate::kernel::actor::actor_ref::UidSelector::ANY),
      Some(cell_a.clone())
    );
    assert_eq!(
      parent.get_single_child(&fn_name, crate::kernel::actor::actor_ref::UidSelector::ANY),
      Some(fn_ref.as_actor_ref())
    );

    let parent_ref = parent.clone();
    let expected_children = vec![cell_a, cell_b];
    let expected_fn = fn_ref.as_actor_ref();
    thread::scope(|scope| {
      scope.spawn(move || {
        for _ in 0..64 {
          assert_eq!(parent_ref.children(), expected_children);
          assert_eq!(
            parent_ref.get_single_child(&fn_name, crate::kernel::actor::actor_ref::UidSelector::ANY),
            Some(expected_fn.clone())
          );
        }
      });
    });

    executor.remove_function_ref(&parent, &fn_ref);
    assert_eq!(parent.get_single_child(fn_ref.path().name(), crate::kernel::actor::actor_ref::UidSelector::ANY), None);
  }

  #[test]
  fn actor_tree_unifies_top_level_user_children() {
    let executor = stage4c2_executor();
    let user = executor.user_guardian().clone();
    let top = executor.try_spawn_user(Props::empty(), Some("shared-name")).unwrap();

    assert!(user.children_hub().is_some_and(|hub| hub.has_child_name("shared-name")));
    assert_eq!(user.child_by_name("shared-name"), Some(top.clone()));
    assert!(executor
      .try_spawn_child_from_weak(&user, Props::empty(), Some("shared-name"), SupervisorStrategy::default_strategy())
      .is_err());

    executor.stop(&top);
    executor.run_until_idle();
    assert!(!user.children_hub().is_some_and(|hub| hub.has_child_name("shared-name")));
    assert_eq!(user.child_by_name("shared-name"), None);
  }

  #[test]
  fn actor_ref_send_system_message_routes_closed_mailbox_watch_without_executor_borrow() {
    let executor = stage4c2_executor();
    let target = executor.try_spawn_user(Props::empty(), Some("closed-target")).unwrap();
    let seen = Arc::new(spin::Mutex::new(Vec::<(ActorRef, bool, bool)>::new()));
    let seen_clone = Arc::clone(&seen);
    let watcher = executor
      .try_spawn_user(
        Props::new(move || {
          let seen = Arc::clone(&seen_clone);
          FnActor(move |_ctx: &mut ActorContext<'_>, msg: Message| {
            if let Some(t) = msg.downcast_ref::<Terminated>() {
              seen.lock().push((t.target().clone(), t.existence_confirmed(), t.address_terminated()));
            }
          })
        }),
        Some("watcher"),
      )
      .unwrap();
    executor.run_until_idle();

    executor.stop(&target);
    executor.run_until_idle();
    assert!(target.mailbox_is_closed());

    // Register watch on watcher cell, then send Watch directly through ActorRef::send_system_message
    // without touching Executor::send_system_message.
    executor.mailbox_of(&watcher).unwrap().with_cell_mut(|cell| {
      cell.death_watch_mut().insert_watching(target.watch_key(), target.clone(), None);
    });
    assert!(target
      .send_system_message(SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() })
      .is_ok());
    // Unwatch on a closed mailbox is also handled directly and silently.
    assert!(target.send_system_message(SystemMessage::Unwatch { watchee: target.clone(), watcher }).is_ok());

    executor.run_until_idle();
    assert_eq!(*seen.lock(), vec![(target, false, false)]);
  }

  #[test]
  fn mailbox_is_released_after_stop_with_refused_system_route() {
    let executor = stage4c2_executor();
    let actor = executor.try_spawn_user(Props::empty(), Some("ephemeral")).unwrap();
    executor.run_until_idle();

    let weak_mailbox: Weak<Mailbox<ActorCell>> =
      Arc::downgrade(actor.mailbox_endpoint().expect("cell actor has a mailbox"));
    executor.stop(&actor);
    executor.run_until_idle();
    drop(actor);

    assert!(weak_mailbox.upgrade().is_none(), "terminated actor's mailbox must be released without reference cycles");
  }

  #[test]
  fn get_single_child_prefers_cell_child_over_same_named_function_ref() {
    let executor = stage4c2_executor();
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    executor.run_until_idle();

    let fn_ref = executor.add_function_ref(&parent, |_, _| {});
    let shared_name = fn_ref.path().name().to_string();
    assert_eq!(
      parent.get_single_child(&shared_name, crate::kernel::actor::actor_ref::UidSelector::ANY),
      Some(fn_ref.as_actor_ref())
    );

    // Insert a cell child with the exact same name after the function ref:
    // Pekko's getSingleChild always prefers the cell child over the function ref.
    let cell_child =
      executor.spawn_child(&parent, Props::empty(), Some(&shared_name), SupervisorStrategy::default_strategy());
    assert_eq!(
      parent.get_single_child(&shared_name, crate::kernel::actor::actor_ref::UidSelector::ANY),
      Some(cell_child)
    );
  }

  #[test]
  fn concurrent_named_child_spawns_reserve_name_atomically() {
    let executor = stage4c2_executor();
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    executor.run_until_idle();

    let shared = Arc::clone(&executor.shared);
    let barrier = Barrier::new(4);
    let outcomes: Vec<Result<ActorRef, ActorCreationError>> = thread::scope(|scope| {
      let mut handles = Vec::new();
      for _ in 0..4 {
        let shared = Arc::clone(&shared);
        let parent = parent.clone();
        let barrier = &barrier;
        handles.push(scope.spawn(move || {
          barrier.wait();
          shared.spawn_named_child(&parent, Props::empty(), "contested")
        }));
      }
      handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let successes = outcomes.iter().filter(|r| r.is_ok()).count();
    let name_taken = outcomes.iter().filter(|r| matches!(r, Err(ActorCreationError::InvalidName(_)))).count();
    assert_eq!(successes, 1, "exactly one concurrent spawn must win the child name: {outcomes:?}");
    assert_eq!(name_taken, 3, "every losing spawn must fail with InvalidActorNameException: {outcomes:?}");
    assert_eq!(parent.children().len(), 1);
  }

  struct DropCounter(Arc<AtomicUsize>);

  impl Drop for DropCounter {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  #[test]
  fn rejected_try_spawn_at_drops_cell_and_mailbox_without_cycle() {
    let executor = stage4c2_executor();
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    executor.run_until_idle();

    let _existing = executor.spawn_named_child(&parent, Props::empty(), "dup").unwrap();

    // 1. Name conflict path (`name_taken`): refused before anything is built, and the recipe dropped immediately.
    let name_taken_drops = Arc::new(AtomicUsize::new(0));
    let token = DropCounter(Arc::clone(&name_taken_drops));
    let props = Props::new(move || {
      let _keep = &token;
      FnActor(|_ctx: &mut ActorContext<'_>, _msg: Message| {})
    });
    let dup_result = executor.draft(parent.path().with_child("dup"), props, Some(&parent)).map(|_| "drafted");
    let Err(ActorCreationError::InvalidName(taken)) = dup_result else {
      panic!("the name is taken: {dup_result:?}");
    };
    assert_eq!(taken.to_string(), "actor name [dup] is not unique!");
    assert_eq!(name_taken_drops.load(Ordering::SeqCst), 1, "rejected name_taken spawn must let go of the recipe");

    // 2. Commit rejection path (terminating / removed parent): draft taken before stop,
    // committed after stop; stored cell + mailbox must be dropped immediately without cycle.
    let commit_reject_drops = Arc::new(AtomicUsize::new(0));
    let token = DropCounter(Arc::clone(&commit_reject_drops));
    let props = Props::new(move || {
      let _keep = &token;
      FnActor(|_ctx: &mut ActorContext<'_>, _msg: Message| {})
    });
    let drafted = executor.draft(parent.path().with_child("after-stop"), props, Some(&parent)).unwrap();
    executor.stop(&parent);
    executor.run_until_idle();
    let rejected = executor.try_spawn_at(
      drafted,
      Some(parent.clone()),
      SupervisorStrategy::default_strategy(),
      SpawnOrigin::Inherited,
      ActorRefKind::Child,
      true,
    );
    assert!(matches!(rejected, Err(ActorCreationError::IllegalState(_))));
    assert_eq!(
      commit_reject_drops.load(Ordering::SeqCst),
      1,
      "commit-rejected spawn must break the mailbox <-> cell cycle"
    );
    assert!(parent.child_by_name("after-stop").is_none());
    // 3. Drafting against an already-stopped parent is rejected immediately at reservation.
    let after_stop_draft = executor.draft(parent.path().with_child("after-stop"), Props::empty(), Some(&parent));
    assert!(matches!(after_stop_draft, Err(ActorCreationError::IllegalState(_))));
  }

  #[test]
  fn try_spawn_at_rejects_named_child_when_parent_entry_was_removed() {
    let executor = stage4c2_executor();
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    executor.run_until_idle();

    let drafted = executor.draft(parent.path().with_child("orphan"), Props::empty(), Some(&parent)).unwrap();
    executor.stop(&parent);
    executor.run_until_idle();
    assert!(!executor.has_parent_entry(&parent));

    let result = executor.try_spawn_at(
      drafted,
      Some(parent.clone()),
      SupervisorStrategy::default_strategy(),
      SpawnOrigin::Inherited,
      ActorRefKind::Child,
      true,
    );
    assert!(matches!(result, Err(ActorCreationError::IllegalState(_))));
    assert!(!executor.has_parent_entry(&parent), "rejected commit must not recreate a deleted ParentEntry");
    assert!(parent.child_by_name("orphan").is_none());
  }

  #[test]
  fn relative_path_group_router_releases_endpoint_and_mailbox_after_stop() {
    use crate::kernel::actor::deploy::GroupKind;
    use crate::kernel::routing::router_config::GroupRouterConfig;

    let mut system = ActorSystem::new("RelativeGroupCycleRelease", Arc::new(ChannelBoundary::new()));
    let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let _worker = system
      .actor_of_named(
        Props::new({
          let received = Arc::clone(&received);
          move || {
            let received = Arc::clone(&received);
            FnActor(move |_ctx: &mut ActorContext<'_>, message: Message| {
              if let Some(&text) = message.downcast_ref::<&'static str>() {
                received.lock().unwrap().push(text);
              }
            })
          }
        }),
        "w1",
      )
      .expect("worker spawns");

    let router = system
      .actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec!["../w1".into()])));
    let weak_mailbox = router.mailbox_weak();

    let dead_letters = system.dead_letters();
    router.tell("while-running", dead_letters.clone());
    system.run_until_idle();
    assert_eq!(received.lock().unwrap().as_slice(), &["while-running"]);

    router.tell(PoisonPill, dead_letters);
    system.run_until_idle();
    drop(router);

    assert!(
      weak_mailbox.upgrade().is_none(),
      "stopped relative-path group router must break the RoutedEndpoint -> routees -> anchor cycle"
    );
  }

  struct FnActor<F>(F);

  impl<F: FnMut(&mut ActorContext<'_>, Message) + Send + 'static> Actor for FnActor<F> {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      (self.0)(context, message);
      Ok(())
    }
  }

  const RECEIVE_ENTER_TIMEOUT: Duration = Duration::from_secs(5);

  struct ReceiveGate {
    entered_tx: sync::Arc<Mutex<mpsc::Sender<()>>>,
    release_rx: sync::Arc<Mutex<mpsc::Receiver<()>>>,
  }

  impl Clone for ReceiveGate {
    fn clone(&self) -> Self {
      Self { entered_tx: sync::Arc::clone(&self.entered_tx), release_rx: sync::Arc::clone(&self.release_rx) }
    }
  }

  impl ReceiveGate {
    fn pair() -> (Self, mpsc::Receiver<()>, mpsc::Sender<()>) {
      let (entered_tx, entered_rx) = mpsc::channel();
      let (release_tx, release_rx) = mpsc::channel();
      let gate =
        Self { entered_tx: sync::Arc::new(Mutex::new(entered_tx)), release_rx: sync::Arc::new(Mutex::new(release_rx)) };
      (gate, entered_rx, release_tx)
    }

    fn enter_and_wait(&self) {
      if let Ok(tx) = self.entered_tx.lock() {
        tx.send(()).ok();
      }
      if let Ok(rx) = self.release_rx.lock() {
        rx.recv().ok();
      }
    }
  }

  struct BlockingDropActor {
    gate: ReceiveGate,
    dropped: sync::Arc<AtomicBool>,
  }

  impl Drop for BlockingDropActor {
    fn drop(&mut self) {
      self.dropped.store(true, Ordering::SeqCst);
    }
  }

  impl Actor for BlockingDropActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.gate.enter_and_wait();
      Ok(())
    }
  }

  struct WakeCounter(atomic::AtomicUsize);

  impl task::Wake for WakeCounter {
    fn wake(self: sync::Arc<Self>) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &sync::Arc<Self>) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  #[test]
  fn fatal_stop_all_publishes_termination_once_after_last_reservation_drops() {
    use core::future::Future;
    use core::pin::Pin;
    use core::task::{Context, Poll};

    let executor = stage4c2_executor();
    let (gate, entered_rx, release_tx) = ReceiveGate::pair();
    let dropped = sync::Arc::new(AtomicBool::new(false));
    let d = sync::Arc::clone(&dropped);
    let actor = executor
      .try_spawn_user(
        Props::new(move || BlockingDropActor { gate: gate.clone(), dropped: sync::Arc::clone(&d) }),
        Some("blocking"),
      )
      .unwrap();
    executor.run_until_idle();

    let mailbox = executor.mailbox_of(&actor).expect("live actor has mailbox");
    let shared = executor.shared_arc();
    let mut future = shared.termination_future();
    let counter = sync::Arc::new(WakeCounter(atomic::AtomicUsize::new(0)));
    let waker = task::Waker::from(sync::Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(Pin::new(&mut future).poll(&mut cx), Poll::Pending));

    actor.tell(1_u32, executor.dead_letters());

    let runner_shared = Arc::clone(&shared);
    let runner = thread::spawn(move || {
      assert!(runner_shared.run_one());
    });

    if let Err(error) = entered_rx.recv_timeout(dilated(RECEIVE_ENTER_TIMEOUT)) {
      drop(release_tx);
      panic!("blocking actor did not enter receive before timeout: {error}");
    }
    shared.mark_fatal();
    shared.stop_all();

    assert!(shared.is_terminated(), "fatal stop_all must close routes immediately");
    assert!(
      !future.is_completed(),
      "fatal termination must not publish completion while a reservation is still active"
    );
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    assert!(shared.is_live(&actor), "the actor lives until its delivery returns");

    release_tx.send(()).expect("blocking actor must be waiting for release");
    runner.join().expect("runner thread must not panic");

    assert!(dropped.load(Ordering::SeqCst), "active cell must be dropped outside locks when closed");
    assert!(!mailbox.has_cell(), "closed mailbox must not retain the cell");
    assert!(!shared.is_live(&actor), "the actor has ended with its delivery");
    assert!(future.is_completed(), "termination must publish once the last reservation drops");
    assert_eq!(counter.0.load(Ordering::SeqCst), 1, "termination waker must fire exactly once");
  }

  // #102: a fatal end takes the actor table away without waiting for a hook
  // that runs on another thread. The actor of that hook lives until the hook
  // returns, for the code the end drops and for the code after it.
  #[test]
  fn an_actor_lives_until_its_hook_returns_although_a_fatal_end_closed_the_system() {
    struct StartsSlowly(ReceiveGate);

    impl Actor for StartsSlowly {
      fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
        self.0.enter_and_wait();
        Ok(())
      }

      fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        Ok(())
      }
    }

    struct AsksInDrop {
      shared: Weak<SharedTables>,
      starting: ActorRef,
      found_live: sync::Arc<AtomicBool>,
    }

    impl Drop for AsksInDrop {
      fn drop(&mut self) {
        let live = self.shared.upgrade().is_some_and(|shared| shared.is_live(&self.starting));
        self.found_live.store(live, Ordering::SeqCst);
      }
    }

    impl Actor for AsksInDrop {
      fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        Ok(())
      }
    }

    let executor = stage4c2_executor();
    let shared = executor.shared_arc();
    let (gate, entered_rx, release_tx) = ReceiveGate::pair();
    let starting = executor.try_spawn_user(Props::new(move || StartsSlowly(gate.clone())), Some("starting")).unwrap();
    let runner_shared = Arc::clone(&shared);
    let runner = thread::spawn(move || runner_shared.run_until_idle());
    if let Err(error) = entered_rx.recv_timeout(dilated(RECEIVE_ENTER_TIMEOUT)) {
      drop(release_tx);
      panic!("the actor did not enter its start hook before the timeout: {error}");
    }
    let found_live = sync::Arc::new(AtomicBool::new(false));
    let (weak, asked, answer) = (Arc::downgrade(&shared), starting.clone(), sync::Arc::clone(&found_live));
    let asks =
      move || AsksInDrop { shared: weak.clone(), starting: asked.clone(), found_live: sync::Arc::clone(&answer) };
    executor.try_spawn_user(Props::new(asks), Some("asking")).unwrap();
    shared.run_until_idle();

    shared.mark_fatal();
    shared.stop_all();

    assert!(found_live.load(Ordering::SeqCst), "the actor lives while the end drops the other cells");
    assert!(shared.is_live(&starting), "the actor lives until its hook returns");
    release_tx.send(()).expect("the actor must be waiting for its release");
    runner.join().expect("the runner thread must not panic");
    assert!(!shared.is_live(&starting), "the actor has ended with its hook");
  }

  type CloseOrderLog = sync::Arc<Mutex<vec::Vec<&'static str>>>;

  struct CloseOrderBoundary {
    channel: ChannelBoundary,
    log: CloseOrderLog,
  }

  impl executor::ShardBoundary for CloseOrderBoundary {
    fn post(&self, envelope: message::Envelope) {
      self.channel.post(envelope);
    }

    fn poll(&self) -> Option<message::Envelope> {
      self.channel.poll()
    }

    fn poll_within(&self, max: Duration) -> Option<message::Envelope> {
      self.channel.poll_within(max)
    }

    fn has_pending(&self) -> bool {
      self.channel.has_pending()
    }

    fn close(&self) {
      self.log.lock().unwrap().push("boundary closed");
      self.channel.close();
    }
  }

  struct CloseOrderActor(CloseOrderLog);

  impl Drop for CloseOrderActor {
    fn drop(&mut self) {
      self.0.lock().unwrap().push("cell dropped");
    }
  }

  impl Actor for CloseOrderActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  struct CloseOrderWaker(CloseOrderLog);

  impl task::Wake for CloseOrderWaker {
    fn wake(self: sync::Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &sync::Arc<Self>) {
      self.0.lock().unwrap().push("termination completed");
    }
  }

  // #957: the cells the closed mailboxes hand back go before the boundary
  // closes and the end completes, so their drop still runs inside the end.
  #[test]
  fn fatal_stop_all_drops_the_cells_of_closed_mailboxes_before_the_boundary_closes() {
    use core::future::Future;
    use core::pin::Pin;
    use core::task::{Context, Poll};

    let log = CloseOrderLog::default();
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "CloseDrainOrder")));
    let executor =
      Executor::new(root, Arc::new(CloseOrderBoundary { channel: ChannelBoundary::new(), log: log.clone() }));
    let for_actor = log.clone();
    let actor = executor.try_spawn_user(Props::new(move || CloseOrderActor(for_actor.clone())), Some("held")).unwrap();
    executor.run_until_idle();
    let mailbox = executor.mailbox_of(&actor).expect("live actor has mailbox");
    assert!(mailbox.has_cell(), "the idle actor's cell must wait in its mailbox");

    let shared = executor.shared_arc();
    let mut future = shared.termination_future();
    let waker = task::Waker::from(sync::Arc::new(CloseOrderWaker(log.clone())));
    assert!(matches!(Pin::new(&mut future).poll(&mut Context::from_waker(&waker)), Poll::Pending));

    shared.mark_fatal();
    shared.stop_all();

    assert_eq!(*log.lock().unwrap(), ["cell dropped", "boundary closed", "termination completed"]);
  }

  // Panics in its `Drop` once, after the log's lock is let go. It does not
  // panic while the thread already unwinds, so a failed assertion that
  // drops it cannot abort the test process.
  struct PanickingDropActor(CloseOrderLog);

  impl Drop for PanickingDropActor {
    fn drop(&mut self) {
      self.0.lock().unwrap().push("cell dropped");
      assert!(std::thread::panicking(), "the cell's drop failed");
    }
  }

  impl Actor for PanickingDropActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  // #971: a panic in the drop of a cell that a closed mailbox hands back
  // unwinds out of `stop_all` before the boundary closes, so `mark_fatal`
  // takes it (as the guard of `terminate_system` calls it) and the next drive
  // closes the boundary and completes the end. Were the cell dropped after
  // the boundary's close, `mark_fatal` would pass the unwind over and the
  // end would complete before the drop ran.
  #[cfg(feature = "test-support")]
  #[test]
  fn a_panic_in_the_drop_of_a_closed_mailboxs_cell_is_marked_fatal_and_the_next_drive_ends_the_system() {
    use core::future::Future;
    use core::pin::Pin;
    use core::task::{Context, Poll};
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let log = CloseOrderLog::default();
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "CloseDrainPanic")));
    let executor =
      Executor::new(root, Arc::new(CloseOrderBoundary { channel: ChannelBoundary::new(), log: log.clone() }));
    let for_actor = log.clone();
    let actor =
      executor.try_spawn_user(Props::new(move || PanickingDropActor(for_actor.clone())), Some("held")).unwrap();
    executor.run_until_idle();
    let mailbox = executor.mailbox_of(&actor).expect("live actor has mailbox");
    assert!(mailbox.has_cell(), "the idle actor's cell must wait in its mailbox");

    let shared = executor.shared_arc();
    let mut future = shared.termination_future();
    let waker = task::Waker::from(sync::Arc::new(CloseOrderWaker(log.clone())));
    assert!(matches!(Pin::new(&mut future).poll(&mut Context::from_waker(&waker)), Poll::Pending));

    let unwound = catch_unwind(AssertUnwindSafe(|| {
      let fatal = FatalOnUnwind::new(&shared);
      shared.stop_all();
      fatal.disarm();
    }));

    assert!(unwound.is_err(), "the cell's drop must unwind out of stop_all");
    assert_eq!(*log.lock().unwrap(), ["cell dropped"], "the unwind must leave the boundary open and the end pending");
    assert!(
      shared.fatal.load(Ordering::Acquire),
      "mark_fatal must take a drop that unwinds before the boundary closes"
    );
    assert!(!future.is_completed());

    Executor::lend(&executor, |_| ());

    assert_eq!(*log.lock().unwrap(), ["cell dropped", "boundary closed", "termination completed"]);
    assert!(future.is_completed(), "the next drive must end the system the unwind left open");
  }

  // #983: the stop that a drive starts for a fatal mark has the same guard as
  // the one of `terminate_system`, so a panic in a cell's drop leaves the mark
  // set and the next drive ends the system.
  #[test]
  fn a_panic_in_the_drop_of_a_cell_on_the_fatal_path_is_marked_fatal_and_the_next_drive_ends_the_system() {
    use core::future::Future;
    use core::pin::Pin;
    use core::task::{Context, Poll};
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let log = CloseOrderLog::default();
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "FatalPathDropPanic")));
    let executor =
      Executor::new(root, Arc::new(CloseOrderBoundary { channel: ChannelBoundary::new(), log: log.clone() }));
    let for_actor = log.clone();
    executor.try_spawn_user(Props::new(move || PanickingDropActor(for_actor.clone())), Some("held")).unwrap();
    executor.run_until_idle();

    let shared = executor.shared_arc();
    let mut future = shared.termination_future();
    let waker = task::Waker::from(sync::Arc::new(CloseOrderWaker(log.clone())));
    assert!(matches!(Pin::new(&mut future).poll(&mut Context::from_waker(&waker)), Poll::Pending));
    shared.mark_fatal();

    let unwound = catch_unwind(AssertUnwindSafe(|| Executor::lend(&executor, |_| ())));

    assert!(unwound.is_err(), "the cell's drop must unwind out of the drive");
    assert_eq!(*log.lock().unwrap(), ["cell dropped"], "the unwind must leave the boundary open and the end pending");
    assert!(shared.fatal.load(Ordering::Acquire), "the guard must mark the unwind fatal");

    Executor::lend(&executor, |_| ());

    assert_eq!(*log.lock().unwrap(), ["cell dropped", "boundary closed", "termination completed"]);
    assert!(future.is_completed(), "the next drive must end the system the unwind left open");
  }

  // Records whether its `Drop` ran while the thread unwound, where a panic
  // would abort the process, and panics in it otherwise.
  struct PanicsOnDrop(sync::Arc<AtomicBool>);

  impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
      if thread::panicking() {
        self.0.store(true, Ordering::SeqCst);
      } else {
        panic!("the callback's capture failed to drop");
      }
    }
  }

  // #983: the stop that ends a fatal delivery which interrupted the end has
  // the guard too, so the drop's panic it swallows leaves the mark set. As on
  // every fatal unwind, the system's termination callbacks that stop took
  // are dropped without running (the #480 row of docs/pekko-differences.md).
  // They are dropped after the unwind is caught, so a callback whose capture
  // panics in its drop does not panic while the thread unwinds.
  #[test]
  fn a_panic_in_the_drop_of_a_cell_when_the_fatal_delivery_ends_the_system_is_marked_fatal() {
    use core::future::Future;
    use core::pin::Pin;
    use core::task::{Context, Poll};

    let log = CloseOrderLog::default();
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "FatalDeliveryDropPanic")));
    let executor =
      Executor::new(root, Arc::new(CloseOrderBoundary { channel: ChannelBoundary::new(), log: log.clone() }));
    let for_actor = log.clone();
    executor.try_spawn_user(Props::new(move || PanickingDropActor(for_actor.clone())), Some("held")).unwrap();
    executor.run_until_idle();
    let callback_runs = sync::Arc::new(atomic::AtomicUsize::new(0));
    let for_callback = sync::Arc::clone(&callback_runs);
    let dropped_while_unwinding = sync::Arc::new(AtomicBool::new(false));
    let capture = PanicsOnDrop(sync::Arc::clone(&dropped_while_unwinding));
    assert!(executor
      .register_system_termination(move || {
        let _capture = &capture;
        for_callback.fetch_add(1, Ordering::SeqCst);
      })
      .is_ok());

    let shared = executor.shared_arc();
    let mut future = shared.termination_future();
    let waker = task::Waker::from(sync::Arc::new(CloseOrderWaker(log.clone())));
    assert!(matches!(Pin::new(&mut future).poll(&mut Context::from_waker(&waker)), Poll::Pending));
    // A fatal delivery interrupted the end that had started.
    shared.inner.with(|s| {
      s.lifecycle.begin_terminating(shared.effective_context_id());
      s.lifecycle.mark_delivery_escaped();
      s.lifecycle.claim_escaped_delivery();
      s.lifecycle.request_fatal_shutdown();
    });

    shared.finish_fatal_termination();

    assert_eq!(*log.lock().unwrap(), ["cell dropped"], "the unwind must leave the boundary open and the end pending");
    assert!(shared.fatal.load(Ordering::Acquire), "the guard must mark the unwind fatal");

    Executor::lend(&executor, |_| ());

    assert_eq!(*log.lock().unwrap(), ["cell dropped", "boundary closed", "termination completed"]);
    assert!(future.is_completed(), "the next drive must end the system the unwind left open");
    assert_eq!(callback_runs.load(Ordering::SeqCst), 0, "a fatal unwind drops the termination callbacks");
    assert!(
      !dropped_while_unwinding.load(Ordering::SeqCst),
      "the callbacks must be dropped after the unwind is caught"
    );
  }

  #[test]
  fn normal_termination_publishes_once_with_zero_active_reservations() {
    use core::future::Future;
    use core::pin::Pin;
    use core::task::{Context, Poll};

    let executor = stage4c2_executor();
    let actor = executor.try_spawn_user(Props::empty(), Some("normal-stop")).unwrap();
    executor.run_until_idle();
    actor.tell(1_u32, executor.dead_letters());
    executor.run_until_idle();

    let mut future = executor.termination_future();
    let counter = sync::Arc::new(WakeCounter(atomic::AtomicUsize::new(0)));
    let waker = task::Waker::from(sync::Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(Pin::new(&mut future).poll(&mut cx), Poll::Pending));

    end_now(&executor);

    assert!(executor.is_terminated());
    assert!(future.is_completed());
    assert_eq!(executor.reservations.live(), 0);
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
  }

  #[test]
  fn nested_run_task_does_not_clobber_outer_in_run_or_trigger_early_termination() {
    let executor = stage4c2_executor();
    let shared = executor.shared_arc();
    let terminated_during_outer_receive = sync::Arc::new(AtomicBool::new(false));
    let inner_delivered = sync::Arc::new(AtomicBool::new(false));

    let inner_flag = sync::Arc::clone(&inner_delivered);
    let actor_b = executor
      .try_spawn_user(
        Props::new(move || {
          let inner_flag = sync::Arc::clone(&inner_flag);
          FnActor(move |_ctx: &mut ActorContext<'_>, _msg: Message| {
            inner_flag.store(true, Ordering::SeqCst);
          })
        }),
        Some("inner-b"),
      )
      .unwrap();

    let shared_for_a = Arc::clone(&shared);
    let term_flag = sync::Arc::clone(&terminated_during_outer_receive);
    let actor_a = executor
      .try_spawn_user(
        Props::new(move || {
          let shared_for_a = Arc::clone(&shared_for_a);
          let term_flag = sync::Arc::clone(&term_flag);
          FnActor(move |_ctx: &mut ActorContext<'_>, _msg: Message| {
            shared_for_a.begin_termination();
            assert!(shared_for_a.run_one());
            term_flag.store(shared_for_a.is_terminated(), Ordering::SeqCst);
          })
        }),
        Some("outer-a"),
      )
      .unwrap();

    executor.run_until_idle();

    let dead_letters = executor.dead_letters();
    actor_a.tell("go-a", dead_letters.clone());
    actor_b.tell("go-b", dead_letters);

    assert!(shared.run_one());
    assert!(inner_delivered.load(Ordering::SeqCst), "nested run_one must deliver actor B's message");
    assert!(
      !terminated_during_outer_receive.load(Ordering::SeqCst),
      "nested run_task must not trigger terminate_system while outer run_task is still active"
    );
    end_now(&shared);
    assert!(shared.is_terminated(), "the end the nested run began must finish once the outer run has returned");
  }

  #[test]
  fn concurrent_out_of_order_frames_remove_their_own_actor_key() {
    let executor = stage4c2_executor();
    let shared = executor.shared_arc();
    let (gate_a, a_entered_rx, a_release_tx) = ReceiveGate::pair();
    let (gate_b, b_entered_rx, b_release_tx) = ReceiveGate::pair();

    let actor_a = executor
      .try_spawn_user(
        Props::new(move || {
          let gate_a = gate_a.clone();
          FnActor(move |_ctx: &mut ActorContext<'_>, _msg: Message| {
            gate_a.enter_and_wait();
          })
        }),
        Some("frame-a"),
      )
      .unwrap();

    let actor_b = executor
      .try_spawn_user(
        Props::new(move || {
          let gate_b = gate_b.clone();
          FnActor(move |_ctx: &mut ActorContext<'_>, _msg: Message| {
            gate_b.enter_and_wait();
          })
        }),
        Some("frame-b"),
      )
      .unwrap();

    executor.run_until_idle();

    let dead_letters = executor.dead_letters();
    actor_a.tell("go-a", dead_letters.clone());
    let shared_a = Arc::clone(&shared);
    let thread_a = thread::spawn(move || {
      assert!(shared_a.run_one());
    });
    if let Err(error) = a_entered_rx.recv_timeout(dilated(RECEIVE_ENTER_TIMEOUT)) {
      drop((a_release_tx, b_release_tx));
      panic!("actor A did not enter receive before timeout: {error}");
    }

    actor_b.tell("go-b", dead_letters);
    let shared_b = Arc::clone(&shared);
    let thread_b = thread::spawn(move || {
      assert!(shared_b.run_one());
    });
    if let Err(error) = b_entered_rx.recv_timeout(dilated(RECEIVE_ENTER_TIMEOUT)) {
      drop((a_release_tx, b_release_tx));
      panic!("actor B did not enter receive before timeout: {error}");
    }

    // An actor runs a frame while its delivery is open.
    let is_running = |actor: &ActorRef| shared.is_running(actor);

    // Actor A exits first while Actor B is still running.
    a_release_tx.send(()).expect("actor A must be waiting for release");
    thread_a.join().expect("thread A must finish cleanly");

    assert!(!is_running(&actor_a), "exited actor A must no longer be marked running");
    assert!(is_running(&actor_b), "still-active actor B must remain marked running after A exits");

    b_release_tx.send(()).expect("actor B must be waiting for release");
    thread_b.join().expect("thread B must finish cleanly");
    assert!(!is_running(&actor_a));
    assert!(!is_running(&actor_b));
  }

  #[test]
  fn api_refusal_panic_while_another_frame_runs_does_not_mark_system_fatal() {
    let executor = stage4c2_executor();
    let (shared, actor) = Executor::lend(&executor, |exec| {
      let (gate, entered_rx, release_tx) = ReceiveGate::pair();
      let actor = exec
        .try_spawn_user(
          Props::new(move || {
            let gate = gate.clone();
            FnActor(move |_ctx: &mut ActorContext<'_>, _msg: Message| {
              gate.enter_and_wait();
            })
          }),
          Some("active-worker"),
        )
        .unwrap();
      exec.run_until_idle();
      ((exec.shared_arc(), entered_rx, release_tx), actor)
    });
    let (shared, entered_rx, release_tx) = shared;

    actor.tell("hold", shared.dead_letters());
    let runner_shared = Arc::clone(&shared);
    let runner = thread::spawn(move || {
      assert!(runner_shared.run_one());
    });
    if let Err(error) = entered_rx.recv_timeout(dilated(RECEIVE_ENTER_TIMEOUT)) {
      drop(release_tx);
      panic!("active worker did not enter receive before timeout: {error}");
    }

    // Simulate an API refusal panic (not inside run_task/terminate_system) while
    // another thread holds an active actor frame on the same SharedTables.
    let panic_result = catch_unwind(std_panic::AssertUnwindSafe(|| {
      Executor::lend(&executor, |_exec| {
        panic!("simulated API refusal");
      });
    }));
    assert!(panic_result.is_err());

    release_tx.send(()).expect("active worker must be waiting for release");
    runner.join().expect("runner must complete cleanly");

    let terminated = Executor::lend(&executor, |exec| exec.is_terminated());
    assert!(!terminated, "API refusal panic on another call must not falsely mark the system fatal");
  }

  #[cfg(feature = "test-support")]
  #[test]
  fn nested_sync_set_state_frames_preserve_outer_stop_observation() {
    use crate::kernel::actor::test_support::fsm::SyncSetStateReply;

    let executor = stage4c2_executor();
    let shared = executor.shared_arc();

    let ack_b = sync::Arc::new(portable_atomic::AtomicBool::new(true));
    let reply_b = Arc::new(LockCell::new(
      LockFactory::new_lock(&sync::SpinLockFactory),
      "test::reply",
      SyncSetStateReply::Unprocessed,
    ));
    let reply_b_for_actor = Arc::clone(&reply_b);
    let actor_b = executor
      .try_spawn_user(
        Props::new(move || {
          let reply_b_for_actor = Arc::clone(&reply_b_for_actor);
          FnActor(move |_ctx: &mut ActorContext<'_>, _msg: Message| {
            reply_b_for_actor.with(|reply| *reply = SyncSetStateReply::Processed(None));
          })
        }),
        Some("sync-b"),
      )
      .unwrap();

    let shared_weak = Arc::downgrade(&shared);
    let shared_for_a = Weak::clone(&shared_weak);
    let actor_b_for_a = actor_b.clone();
    let ack_b_for_a = sync::Arc::clone(&ack_b);
    let reply_b_for_a = Arc::clone(&reply_b);
    let ack_a = sync::Arc::new(portable_atomic::AtomicBool::new(true));
    let reply_a = Arc::new(LockCell::new(
      LockFactory::new_lock(&sync::SpinLockFactory),
      "test::reply",
      SyncSetStateReply::Unprocessed,
    ));
    let reply_a_for_actor = Arc::clone(&reply_a);
    let actor_a = executor
      .try_spawn_user(
        Props::new(move || {
          let shared_for_a = Weak::clone(&shared_for_a);
          let actor_b_for_a = actor_b_for_a.clone();
          let ack_b_for_a = sync::Arc::clone(&ack_b_for_a);
          let reply_b_for_a = Arc::clone(&reply_b_for_a);
          let reply_a_for_actor = Arc::clone(&reply_a_for_actor);
          FnActor(move |ctx: &mut ActorContext<'_>, _msg: Message| {
            // Mark outer actor A's sync frame stopped via stop(self), then run a nested
            // sync set_state on actor B which must not overwrite A's frame state.
            let self_ref = ctx.self_ref();
            ctx.stop(&self_ref);
            let shared_for_a = shared_for_a.upgrade().expect("SharedTables must remain live during sync_set_state");
            let inner = shared_for_a.receive_sync_set_state(
              &actor_b_for_a,
              &ack_b_for_a,
              Message::new("inner-set-state"),
              Arc::clone(&reply_b_for_a),
            );
            assert!(inner.is_ok(), "nested sync_set_state on B must succeed: {inner:?}");
            reply_a_for_actor.with(|reply| *reply = SyncSetStateReply::Processed(None));
          })
        }),
        Some("sync-a"),
      )
      .unwrap();

    executor.run_until_idle();

    let result = shared.receive_sync_set_state(&actor_a, &ack_a, Message::new("outer-set-state"), Arc::clone(&reply_a));
    assert_eq!(
      result.as_ref().map_err(String::as_str),
      Err("underlying actor is terminated"),
      "outer sync_set_state must report termination: {result:?}"
    );
    assert!(
      reply_a.with(|reply| matches!(reply, SyncSetStateReply::Processed(None))),
      "outer actor A must complete processing before termination is reported"
    );

    drop((actor_a, actor_b, shared, executor));
    assert!(shared_weak.upgrade().is_none(), "SharedTables must not leak via Arc cycle");
  }

  #[cfg(feature = "test-support")]
  #[test]
  fn receive_directly_releases_cell_outside_locks_when_closed_during_receive() {
    let executor = stage4c2_executor();
    let (gate, entered_rx, release_tx) = ReceiveGate::pair();
    let dropped = sync::Arc::new(AtomicBool::new(false));
    let d = sync::Arc::clone(&dropped);
    let actor = executor
      .try_spawn_user(
        Props::new(move || BlockingDropActor { gate: gate.clone(), dropped: sync::Arc::clone(&d) }),
        Some("direct-close"),
      )
      .unwrap();
    executor.run_until_idle();

    let mailbox = executor.mailbox_of(&actor).expect("live actor has mailbox");
    let shared = executor.shared_arc();
    let dead_letters = shared.dead_letters();
    let runner_shared = Arc::clone(&shared);
    let runner_actor = actor;
    let runner = thread::spawn(move || runner_shared.receive_directly(&runner_actor, Message::new("go"), dead_letters));

    if let Err(error) = entered_rx.recv_timeout(dilated(RECEIVE_ENTER_TIMEOUT)) {
      drop(release_tx);
      panic!("direct-close actor did not enter receive before timeout: {error}");
    }
    shared.stop_all();
    release_tx.send(()).expect("direct-close actor must be waiting for release");
    let outcome = runner.join().expect("receive_directly must not panic when mailbox closes mid-run");
    assert!(matches!(outcome, RunOutcome::Completed));
    assert!(dropped.load(Ordering::SeqCst), "cell must be dropped when mailbox closed during receive_directly");
    assert!(!mailbox.has_cell(), "closed mailbox must not retain the cell");
  }

  // #688 C2 (M-1): an envelope that the boundary delivers while its
  // recipient is running reaches the recipient's open mailbox, as Pekko's
  // `Dispatcher.dispatch` (`Dispatcher.scala:80-84`) enqueues without asking
  // whether the actor is running.
  #[test]
  fn issue688_boundary_envelope_reaches_an_open_mailbox_with_its_cell_out() {
    let executor = stage4c2_executor();
    let (dead, _bus) = record_dead_letters(&executor);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let received = observed.clone();
    let shared = Arc::downgrade(&executor.shared_arc());
    let actor = executor
      .try_spawn_user(
        Props::new(move || {
          let (shared, received) = (shared.clone(), received.clone());
          FnActor(move |ctx: &mut ActorContext<'_>, message: Message| {
            let tag = *message.downcast_ref::<&str>().unwrap();
            received.lock().unwrap().push(tag);
            if tag == "hold" {
              let shared = shared.upgrade().unwrap();
              let target = ctx.self_ref();
              let mailbox = shared.mailbox_of(&target).unwrap();
              assert!(!mailbox.is_closed() && !mailbox.has_cell());
              let sender = shared.dead_letters();
              target.tell("mailbox-control", sender.clone());
              boundary_alias(&shared, &target).tell("busy-boundary", sender);
              assert!(shared.run_one(), "the nested driver must consume the boundary envelope");
            }
          })
        }),
        Some("busy-target"),
      )
      .unwrap();
    executor.run_until_idle();
    let alias = boundary_alias(&executor, &actor);
    let sender = executor.dead_letters();
    alias.tell("idle-boundary", sender.clone());
    executor.run_until_idle();
    actor.tell("hold", sender.clone());
    executor.run_until_idle();
    executor.stop(&actor);
    executor.run_until_idle();
    alias.tell("closed-boundary", sender);
    executor.run_until_idle();

    let dead: Vec<_> = dead.lock().unwrap().iter().map(|(_, tag)| *tag).collect();
    assert_eq!(
      (observed.lock().unwrap().as_slice(), dead.as_slice()),
      (&["idle-boundary", "hold", "mailbox-control", "busy-boundary"][..], &["closed-boundary"][..]),
    );
  }

  fn boundary_alias(executor: &SharedTables, actor: &ActorRef) -> ActorRef {
    let (id, generation) = actor.key();
    ActorRef::new(id, generation, actor.path(), executor.boundary.clone())
  }

  struct RegistersOnStop {
    system: actor_system::WeakActorSystem,
    log: Arc<Mutex<Vec<String>>>,
  }

  impl Actor for RegistersOnStop {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.log.lock().unwrap().push("queued delivery".to_string());
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      let log = self.log.clone();
      let accepted =
        self.system.register_on_termination(move || log.lock().unwrap().push("late callback ran".to_string()));
      self.log.lock().unwrap().push(format!("post_stop registration ok {}", accepted.is_ok()));
      Ok(())
    }
  }

  // #688 C3: a reserved end that a lend takes up waits for the work queued
  // before it, and runs inside the lend, so a `post_stop` that registers a
  // termination callback reaches the system it is ending.
  #[test]
  fn issue688_reserved_termination_runs_queued_work_first_and_accepts_post_stop_registration() {
    let mut system = ActorSystem::new("ReservedTermination", Arc::new(ChannelBoundary::new()));
    let log = Arc::new(Mutex::new(Vec::new()));
    let weak = system.downgrade();
    let actor_log = log.clone();
    let actor = system.actor_of(Props::new(move || RegistersOnStop { system: weak.clone(), log: actor_log.clone() }));
    system.run_until_idle();
    actor.tell("go", system.dead_letters());
    Executor::lend(system.executor_for_test(), |executor| executor.reserve_termination());
    system.run_until_idle();
    assert_eq!(*log.lock().unwrap(), ["queued delivery", "post_stop registration ok true", "late callback ran"]);
    assert!(system.when_terminated().is_completed());
  }
}

#[test]
fn user_guardian_receive_keeps_a_newer_failure_sender_of_the_same_child() {
  let executor = death_watch_executor();
  executor.set_guardian_strategy(SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Resume));
  let child = executor.try_spawn_user(Props::new(|| Guardian), Some("child")).unwrap();
  executor.run_until_idle();
  child.tell(Kill, executor.dead_letters());
  executor.run_until_idle();
  assert_eq!(executor.inner.with(|s| s.user_guardian_last_sender.clone()), Some(child.clone()));

  let started_with = executor.user_guardian_sender_generation();
  child.tell(Kill, executor.dead_letters());
  executor.run_until_idle();
  executor.complete_user_guardian_receive(started_with);
  assert_eq!(
    executor.inner.with(|s| s.user_guardian_last_sender.clone()),
    Some(child),
    "the same child failing again during the receive leaves a newer record"
  );

  executor.complete_user_guardian_receive(executor.user_guardian_sender_generation());
  assert_eq!(executor.inner.with(|s| s.user_guardian_last_sender.clone()), None);
}

#[test]
fn a_valid_user_guardian_watch_delivery_clears_the_failure_sender() {
  let executor = death_watch_executor();
  executor.set_guardian_strategy(SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Resume));
  let user = executor.user_guardian().clone();
  let failing = executor.try_spawn_user(Props::new(|| Guardian), Some("failing")).unwrap();
  let target = executor.try_spawn_user(Props::new(|| Guardian), Some("target")).unwrap();
  executor.run_until_idle();
  failing.tell(Kill, executor.dead_letters());
  executor.run_until_idle();
  assert_eq!(executor.inner.with(|s| s.user_guardian_last_sender.clone()), Some(failing));
  executor.stop(&target);
  executor.run_until_idle();
  assert!(executor.is_actor_terminated(&target));

  executor.watch_with(&user, &target, "custom-notice");
  let delivery = executor.boundary.poll().unwrap();
  assert!(delivery.message().downcast_ref::<UserGuardianWatchDelivery>().is_some());
  let (recipient, message, sender) = delivery.into_parts();
  assert!(executor.deliver(recipient.unwrap(), message, sender, None));
  assert!(executor.inner.with(|s| s.user_guardian_pending_watches.is_empty()));
  assert_eq!(
    executor.inner.with(|s| s.user_guardian_last_sender.clone()),
    None,
    "/user completed a valid watch notice after deciding the failure"
  );
  assert!(!executor.guardian_is_down(&user));
}

#[test]
fn a_failed_delayed_restart_drops_the_old_frame_before_the_original_cause() {
  struct Mark(&'static str, Arc<Mutex<Vec<&'static str>>>);
  impl Mark {
    fn fail(&self) {
      std_panic::panic_any(Self("cause", Arc::clone(&self.1)));
    }
  }
  impl Drop for Mark {
    fn drop(&mut self) {
      self.1.lock().unwrap().push(self.0);
    }
  }

  struct FailsOnRestart {
    reject_timeout: bool,
    log: Arc<Mutex<Vec<&'static str>>>,
  }
  impl Actor for FailsOnRestart {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.actor_of(Props::empty(), "child").unwrap();
      let frame = Mark("frame", Arc::clone(&self.log));
      context.change_behavior(move |_, _| {
        frame.fail();
        Ok(())
      });
      Ok(())
    }
    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      if self.reject_timeout {
        context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_secs(100_000_000)));
      } else {
        panic!("postRestart");
      };
      Ok(())
    }
  }

  let mut traces = Vec::new();
  for reject_timeout in [false, true] {
    let executor = catching_executor("DeathWatch");
    let log = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::clone(&log);
    let actor = executor
      .try_spawn_user(Props::new(move || FailsOnRestart { reject_timeout, log: Arc::clone(&events) }), Some("actor"))
      .unwrap();
    executor.run_until_idle();
    actor.tell("fail", executor.dead_letters());
    executor.run_until_idle();
    assert!(executor.is_actor_terminated(&actor));
    traces.push(log.lock().unwrap().clone());
  }
  assert_eq!(traces, [["frame", "cause"], ["frame", "cause"]]);
}

/// Starts the end of the system behind `executor` and drives it until it
/// closes.
fn end_now(executor: &SharedTables) {
  executor.begin_termination();
  settle_now(executor);
}

/// Drives the system behind `executor` until no work is left and closes it
/// if its end is done, standing in for the settle point a holder of the
/// permit reaches.
fn settle_now(executor: &SharedTables) {
  executor.run_until_idle();
  if executor.inner.with(|s| s.lifecycle.take_finish_ready()) {
    executor.finish_termination();
  }
}

// The system closes in one place, under one guard for an unwind (#983):
// a second caller of `stop_all` would be a second way to end the system,
// with a guard of its own or none.
#[test]
fn stop_all_has_a_single_caller() {
  let source = include_str!("executor_value.rs");
  assert_eq!(source.matches("self.stop_all()").count(), 1, "only finish_termination may call stop_all");
}

mod parallel_isolation_c1_to_c4_tests {
  use super::*;

  struct IdleActor;

  impl Actor for IdleActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  fn new_executor(name: &str) -> Executor {
    let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", name)));
    Executor::new(root, Arc::new(ChannelBoundary::new()))
  }

  /// C1 (#1224, #2197): `hook_child_creation_refused` is tracked per parent
  /// `ChildrenHub` so a refusal recorded for parent A never leaks into parent B.
  #[test]
  fn c1_hook_child_creation_refused_is_isolated_per_parent() {
    let executor = new_executor("IsolationC1");
    let parent_a = executor.try_spawn_user(Props::new(|| IdleActor), None).unwrap();
    let parent_b = executor.try_spawn_user(Props::new(|| IdleActor), None).unwrap();
    executor.run_until_idle();

    let hub_a = parent_a.children_hub().expect("parent A hub");
    let hub_b = parent_b.children_hub().expect("parent B hub");
    hub_a.note_hook_child_creation_refused();
    assert!(!hub_b.swap_hook_child_creation_refused(false), "refusal on parent A must not mark parent B refused");
    assert!(hub_a.swap_hook_child_creation_refused(false), "parent A keeps its own refusal mark until consumed");
  }

  /// C2 (#1224, #2197): `InRunGuard` tracks its run frame per execution
  /// context so another thread finishing its run cannot steal an active
  /// thread's `UserGuardianFailure` completion flag.
  #[test]
  fn c2_in_run_guard_run_frames_are_isolated_per_context() {
    let executor = Arc::new(new_executor("IsolationC2"));
    let guard_a = InRunGuard::try_enter(&executor).expect("executor open");
    let ctx_a = guard_a.context;
    let flag_a = Arc::new(AtomicBool::new(false));
    executor.inner.with(|s| {
      let frame = s.run_frames.iter_mut().rev().find(|(context, _)| Some(*context) == ctx_a).expect("frame A exists");
      frame.1 = Some(Arc::clone(&flag_a));
    });

    // Thread B enters and leaves its own InRunGuard while Thread A is still inside its frame.
    let other = Arc::clone(&executor);
    let b_released = thread::spawn(move || {
      let guard_b = InRunGuard::try_enter(&other).expect("executor open");
      assert_ne!(guard_b.context, ctx_a, "distinct threads must have distinct context IDs");
      guard_b.finish()
    })
    .join()
    .expect("thread B completed");

    assert!(!b_released, "thread B must not steal thread A's run frame flag");
    assert!(!flag_a.load(Ordering::Acquire), "thread A's after_run flag must remain false until A finishes");

    let _a_released = guard_a.finish();
    assert!(flag_a.load(Ordering::Acquire), "thread A's own finish must mark its after_run flag");
  }
}

mod active_runs_termination_c7_tests {
  use super::*;
  use crate::kernel::actor::setup::ActorSystemSetup;
  use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
  use crate::kernel::tests::CondvarSignal;
  use fraktor_actor_port::{
    DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
  };
  use std::panic::{catch_unwind, AssertUnwindSafe};

  fn new_executor(name: &str) -> Executor {
    let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", name)));
    Executor::new(root, Arc::new(ChannelBoundary::new()))
  }

  /// #2317: a settle this context gives up because another context drives
  /// the end is owed to that drive, which settles once more before it lets
  /// go; the drive's own settle owes nothing.
  #[test]
  fn a_settle_turned_away_by_another_drive_is_owed_to_it() {
    let executor = new_executor("TurnedAwaySettleOwed");
    let own = executor.effective_context_id();
    let other = own.map(|own| own.wrapping_add(1));
    executor.inner.with(|s| {
      s.lifecycle.request_end();
      s.lifecycle.begin_terminating(other);
    });

    executor.settle_after_run();
    assert!(executor.inner.with(|s| s.lifecycle.is_terminating()), "the other context still drives the end");
    assert!(executor.inner.with(|s| s.lifecycle.finish_drive(false)), "the turned-away settle is owed to the drive");

    executor.inner.with(|s| s.lifecycle.begin_terminating(own));
    executor.settle_after_run();
    assert!(!executor.inner.with(|s| s.lifecycle.finish_drive(false)), "the drive's own settle owes nothing");

    // A host that names no context has one context alone driving the
    // system: an unnamed settle during an unnamed drive is a call back from
    // the drive's own stack, and owing it would keep the drive going round.
    executor.inner.with(|s| {
      s.lifecycle.begin_terminating(None);
      s.lifecycle.owe_drive(None);
      assert!(!s.lifecycle.finish_drive(false), "a settle of the unnamed driving context owes nothing");
      s.lifecycle.begin_terminating(None);
      s.lifecycle.owe_drive(Some(1));
      assert!(s.lifecycle.finish_drive(false), "a settle of a named context during an unnamed drive is owed");
    });
  }

  /// Holds the thread that asks `has_pending` once, at the `Hooks` stage of
  /// the end, while `hold` runs (#2317).
  struct HoldAtHooks {
    channel: ChannelBoundary,
    hold: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    executor: Mutex<Option<sync::Weak<SharedTables>>>,
  }

  impl ShardBoundary for HoldAtHooks {
    fn post(&self, envelope: Envelope) {
      self.channel.post(envelope);
    }

    fn poll(&self) -> Option<Envelope> {
      self.channel.poll()
    }

    fn poll_within(&self, max: Duration) -> Option<Envelope> {
      self.channel.poll_within(max)
    }

    fn has_pending(&self) -> bool {
      let at_hooks = self
        .executor
        .lock()
        .unwrap()
        .as_ref()
        .and_then(sync::Weak::upgrade)
        .is_some_and(|shared| shared.inner.with(|s| s.lifecycle.end().map(|end| end.stage)) == Some(EndStage::Hooks));
      if at_hooks {
        let hold = self.hold.lock().unwrap().take();
        if let Some(hold) = hold {
          hold();
        }
      }
      self.channel.has_pending()
    }

    fn close(&self) {
      self.channel.close();
    }
  }

  /// #2317: while this thread drives the end and has found the `Hooks` stage
  /// incomplete, another thread completes the stage and settles; its settle
  /// is turned away by the drive. The drive settles once more before it lets
  /// go, so the end moves past the stage without another call into the
  /// system.
  #[test]
  fn the_drive_settles_again_for_a_settle_it_turned_away() {
    let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "TurnedAwaySettleRedrive")));
    let boundary =
      Arc::new(HoldAtHooks { channel: ChannelBoundary::new(), hold: Mutex::new(None), executor: Mutex::new(None) });
    let executor = Executor::new(root, boundary.clone());
    let shared = executor.shared_arc();
    *boundary.executor.lock().unwrap() = Some(sync::Arc::downgrade(&shared));
    // A hook whose `TerminationHook` waits at the boundary, so the stage
    // waits for it with nothing in the manual queue.
    let hook = executor.dead_letters();
    executor.inner.with(|s| s.termination_hooks.push(hook));
    let other = sync::Arc::clone(&shared);
    *boundary.hold.lock().unwrap() = Some(Box::new(move || {
      thread::spawn(move || {
        other.inner.with(|s| s.termination_hooks.clear());
        other.settle_after_run();
        assert!(
          other.inner.with(|s| s.lifecycle.end().map(|end| end.stage)) == Some(EndStage::Hooks),
          "the drive held at the stage turns the other thread's settle away"
        );
      })
      .join()
      .unwrap();
    }));

    executor.begin_termination();
    executor.settle_after_run();

    assert!(boundary.hold.lock().unwrap().is_none(), "the drive was held at the `Hooks` stage");
    assert!(
      executor.inner.with(|s| s.lifecycle.end().map(|end| end.stage)) != Some(EndStage::Hooks),
      "the drive settled again and moved the end past the stage the other thread completed"
    );
  }

  /// #2336: a settle another context gives up because the termination
  /// callbacks are being driven is settled once more by their driver, so the
  /// requested end starts without a later call into the system.
  #[test]
  fn a_settle_turned_away_while_termination_callbacks_run_is_settled_after_them() {
    let executor = new_executor("CallbacksSettleOwed");
    let other = executor.effective_context_id().map(|own| own.wrapping_add(1));
    executor.inner.with(|s| s.lifecycle.request_end());
    let tables = Arc::downgrade(&executor.shared);
    let started_inside = Arc::new(AtomicBool::new(true));
    let seen = Arc::clone(&started_inside);
    let first = AtomicBool::new(true);
    executor.on_termination(move |_| {
      let Some(tables) = tables.upgrade() else {
        return;
      };
      if first.swap(false, Ordering::SeqCst) {
        let decision = tables.inner.with(|s| s.settle_decision_from(other, false, true));
        assert!(decision == TerminationSettleDecision::Idle, "the other context's settle is turned away");
        seen.store(tables.inner.with(|s| s.lifecycle.end().is_some()), Ordering::SeqCst);
      }
    });
    let target = executor.user_guardian().clone();

    executor.run_termination_callbacks(&target);

    assert!(!started_inside.load(Ordering::SeqCst), "the settle inside the callbacks is turned away");
    assert!(executor.inner.with(|s| s.lifecycle.end().is_some()), "the callbacks' driver settles the end on");
  }

  /// #707, #2336: a settle the callbacks' driver makes from inside a
  /// callback is not owed: the end waits for a drive outside the callback.
  #[test]
  fn a_settle_of_the_callbacks_driver_itself_is_not_owed() {
    let executor = new_executor("CallbacksOwnSettle");
    executor.inner.with(|s| s.lifecycle.request_end());
    let tables = Arc::downgrade(&executor.shared);
    let first = AtomicBool::new(true);
    executor.on_termination(move |_| {
      let Some(tables) = tables.upgrade() else {
        return;
      };
      if first.swap(false, Ordering::SeqCst) {
        tables.settle_after_run();
      }
    });
    let target = executor.user_guardian().clone();

    executor.run_termination_callbacks(&target);

    assert!(executor.inner.with(|s| s.lifecycle.end().is_none()), "the end waits for a drive outside the callbacks");
  }

  /// #2336: a settle given up while the callbacks run nested in the drive of
  /// the end is owed to that drive, also when it is the same context.
  #[test]
  fn a_settle_owed_to_the_callbacks_passes_to_the_drive_of_the_end() {
    let executor = new_executor("CallbacksOwedToDrive");
    let own = executor.effective_context_id();
    executor.inner.with(|s| {
      s.lifecycle.request_end();
      s.lifecycle.begin_terminating(own);
      s.lifecycle.owe_callbacks(own.map(|own| own.wrapping_add(1)));
      assert!(!s.lifecycle.finish_callbacks(), "the callbacks' driver leaves the settle to the drive");
      assert!(s.lifecycle.finish_drive(false), "the drive settles once more");
    });
  }

  /// #2337: `hand_boundary_to_pool` retries while `has_pending` is true even
  /// when `poll` returns `None` once before the posted envelope becomes
  /// visible, so a `TerminationHookDone` is never stranded at the boundary.
  #[test]
  fn hand_boundary_to_pool_retries_when_has_pending_precedes_poll_visibility() {
    struct NoOpPoolExecutor;
    impl DispatcherExecutor for NoOpPoolExecutor {
      fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
        drop(task);
        Ok(())
      }

      fn shutdown(&self) {}
    }

    struct NoOpPoolFactory;
    impl DispatcherExecutorFactory for NoOpPoolFactory {
      fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
        Box::new(NoOpPoolExecutor)
      }

      fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
        Box::new(NoOpPoolExecutor)
      }
    }

    struct DelayedVisibleBoundary {
      channel: ChannelBoundary,
      empty_polls_left: AtomicUsize,
    }

    impl ShardBoundary for DelayedVisibleBoundary {
      fn post(&self, envelope: Envelope) {
        self.channel.post(envelope);
      }

      fn poll(&self) -> Option<Envelope> {
        if self.empty_polls_left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
          return None;
        }
        self.channel.poll()
      }

      fn poll_within(&self, max: Duration) -> Option<Envelope> {
        self.channel.poll_within(max)
      }

      fn has_pending(&self) -> bool {
        self.empty_polls_left.load(Ordering::SeqCst) > 0 || self.channel.has_pending()
      }

      fn close(&self) {
        self.channel.close();
      }
    }

    struct NoOpSignal;
    impl WakeSignal for NoOpSignal {
      fn notify(&self) {}

      fn wait(&self, _timeout: Duration) -> bool {
        false
      }
    }

    struct NoOpSignalFactory;
    impl WakeSignalFactory for NoOpSignalFactory {
      fn new_signal(&self) -> Box<dyn WakeSignal> {
        Box::new(NoOpSignal)
      }
    }

    let boundary =
      Arc::new(DelayedVisibleBoundary { channel: ChannelBoundary::new(), empty_polls_left: AtomicUsize::new(1) });
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(NoOpPoolFactory), Throughput::new(1));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(NoOpSignalFactory)))
      .with_setup(dispatchers);
    let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "DelayedBoundary")));
    let shard = Arc::clone(&boundary) as Arc<dyn ShardBoundary>;
    let parts = SystemParts::new(root.root().address().system(), &shard, &setup, None);
    let executor = Executor::new_for_system(
      root,
      shard,
      parts,
      None,
      FatalErrorSettings::defaults(),
      &setup,
      None,
      Weak::new(),
      None,
    );
    let target = executor.system_guardian.clone();
    boundary.post(Envelope::new(target.clone(), Message::new("hook-done"), target));
    executor.inner.with(|s| s.lifecycle.request_end());

    executor.hand_boundary_to_pool();

    assert_eq!(boundary.empty_polls_left.load(Ordering::SeqCst), 0, "the transient empty poll was observed");
    assert!(!boundary.has_pending(), "the envelope was drained from the boundary after retrying");
    assert!(!executor.manual.is_empty(), "the drained envelope was submitted to the pool");
  }

  /// #2336: when a termination callback unwinds without a catcher while no end
  /// drive is active, `TerminationCallbackDriver::drop` still settles an owed
  /// settle from another context instead of dropping it.
  #[test]
  fn an_unwinding_termination_callback_still_settles_an_owed_end() {
    let executor = new_executor("CallbacksUnwindSettleOwed");
    let other = executor.effective_context_id().map(|own| own.wrapping_add(1));
    executor.inner.with(|s| s.lifecycle.request_end());
    let tables = Arc::downgrade(&executor.shared);
    let first = AtomicBool::new(true);
    executor.on_termination(move |_| {
      if first.swap(false, Ordering::SeqCst) {
        if let Some(tables) = tables.upgrade() {
          let decision = tables.inner.with(|s| s.settle_decision_from(other, false, true));
          assert!(decision == TerminationSettleDecision::Idle, "the other context's settle is turned away");
        }
        panic!("callback unwind");
      }
    });
    let target = executor.user_guardian().clone();

    let unwound = catch_unwind(AssertUnwindSafe(|| executor.run_termination_callbacks(&target)));

    assert!(unwound.is_err(), "the callback unwound without a catcher");
    assert!(executor.inner.with(|s| s.lifecycle.end().is_some()), "the unwinding callback driver settled the owed end");
  }

  /// #2336, #578: a callback panic `P1` caught before the owed re-settle and
  /// a nested callback panic `P2` during the re-settle are each reported as
  /// an `Error` from the dispatcher, in the order they happened, and neither
  /// reaches the caller, as Pekko's `reportFailure` reports each callback
  /// that throws (`AbstractDispatcher.scala:220-224`).
  #[test]
  fn owed_resettle_reports_each_callback_panic_without_raising_it() {
    /// The source and the message of each `Error` event.
    type Reported = Vec<(String, Option<String>)>;
    struct ErrorMessages(Arc<Mutex<Reported>>);
    impl EventSink for ErrorMessages {
      fn publish(&self, event: &dyn logging::LogEvent) {
        if event.level() == logging::LogLevel::Error {
          let message = event.message().map(String::from);
          self.0.lock().unwrap().push((event.log_source().to_string(), message));
        }
      }

      fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
      }
    }

    let executor = catching_executor("CallbacksResettleReportsEachPanic");
    let errors = Arc::new(Mutex::new(Vec::new()));
    executor.set_event_sink(Arc::new(ErrorMessages(Arc::clone(&errors))));
    let other = executor.effective_context_id().map(|own| own.wrapping_add(1));
    let first_target = executor.function_ref("first-target", |_, _| {});
    let _nested_target = executor.function_ref("nested-target", |_, _| {});
    executor.inner.with(|s| s.lifecycle.request_end());
    let tables = Arc::downgrade(&executor.shared);
    let calls = AtomicUsize::new(0);
    executor.on_termination(move |_| {
      let step = calls.fetch_add(1, Ordering::SeqCst);
      if step == 0 {
        if let Some(tables) = tables.upgrade() {
          let decision = tables.inner.with(|s| s.settle_decision_from(other, false, true));
          assert!(decision == TerminationSettleDecision::Idle, "the other context's settle is turned away");
        }
        panic!("panic-p1");
      }
      assert!(step != 1, "panic-p2");
    });

    let returned = catch_unwind(AssertUnwindSafe(|| executor.run_termination_callbacks(&first_target)));

    assert!(returned.is_ok(), "a caught callback panic never reaches the caller");
    let source = String::from(DISPATCHER_LOG_SOURCE);
    assert_eq!(
      *errors.lock().unwrap(),
      [(source.clone(), Some(String::from("panic-p1"))), (source, Some(String::from("panic-p2")))],
      "each callback panic is reported once, in order"
    );
  }

  /// #578: a callback panic whose payload panics in `Drop`, reported to a sink
  /// that panics on the `Error`, neither aborts nor reaches the caller. The
  /// sink's unwind drops only a clone of the event, and the payload is dropped
  /// afterwards under the catcher, so the callback after it still runs.
  #[test]
  fn a_panicking_report_of_a_payload_that_panics_in_drop_leaves_the_callbacks_running() {
    struct PanicsOnDrop;
    impl Drop for PanicsOnDrop {
      fn drop(&mut self) {
        panic!("payload drop");
      }
    }
    struct PanicsOnError;
    impl EventSink for PanicsOnError {
      fn publish(&self, event: &dyn logging::LogEvent) {
        assert!(event.level() != logging::LogLevel::Error, "sink fails on the report");
      }

      fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
      }
    }

    let executor = catching_executor("CallbackPayloadPanicsInDrop");
    executor.set_event_sink(Arc::new(PanicsOnError));
    let target = executor.function_ref("target", |_, _| {});
    executor.on_termination(|_| std_panic::panic_any(PanicsOnDrop));
    let after = Arc::new(AtomicUsize::new(0));
    executor.on_termination({
      let after = Arc::clone(&after);
      move |_| {
        after.fetch_add(1, Ordering::SeqCst);
      }
    });

    let returned = catch_unwind(AssertUnwindSafe(|| executor.run_termination_callbacks(&target)));

    assert!(returned.is_ok(), "the callback panic never reaches the caller");
    assert_eq!(after.load(Ordering::SeqCst), 1, "the callback after the failing one runs");
  }

  /// #2337: `hand_boundary_to_pool` yields after one finite batch and schedules
  /// a follow-up internal task when more envelopes wait, so a 1-worker pool
  /// never starves while another thread keeps posting to the boundary.
  #[test]
  fn hand_boundary_to_pool_yields_after_one_batch_and_schedules_follow_up() {
    struct NoOpPoolExecutor;
    impl DispatcherExecutor for NoOpPoolExecutor {
      fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
        drop(task);
        Ok(())
      }

      fn shutdown(&self) {}
    }

    struct NoOpPoolFactory;
    impl DispatcherExecutorFactory for NoOpPoolFactory {
      fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
        Box::new(NoOpPoolExecutor)
      }

      fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
        Box::new(NoOpPoolExecutor)
      }
    }

    struct NoOpSignal;
    impl WakeSignal for NoOpSignal {
      fn notify(&self) {}

      fn wait(&self, _timeout: Duration) -> bool {
        false
      }
    }

    struct NoOpSignalFactory;
    impl WakeSignalFactory for NoOpSignalFactory {
      fn new_signal(&self) -> Box<dyn WakeSignal> {
        Box::new(NoOpSignal)
      }
    }

    struct ContinuousBoundary {
      remaining: AtomicUsize,
      target: Mutex<Option<ActorRef>>,
    }

    impl ShardBoundary for ContinuousBoundary {
      fn post(&self, _envelope: Envelope) {}

      fn poll(&self) -> Option<Envelope> {
        if self.remaining.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_err() {
          return None;
        }
        let target = self.target.lock().unwrap().clone()?;
        Some(Envelope::new(target.clone(), Message::new("stream"), target))
      }

      fn poll_within(&self, _max: Duration) -> Option<Envelope> {
        self.poll()
      }

      fn has_pending(&self) -> bool {
        self.remaining.load(Ordering::SeqCst) > 0
      }

      fn close(&self) {}
    }

    let boundary = Arc::new(ContinuousBoundary { remaining: AtomicUsize::new(200), target: Mutex::new(None) });
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(NoOpPoolFactory), Throughput::new(1));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(NoOpSignalFactory)))
      .with_setup(dispatchers);
    let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "BoundedBatch")));
    let shard = Arc::clone(&boundary) as Arc<dyn ShardBoundary>;
    let parts = SystemParts::new(root.root().address().system(), &shard, &setup, None);
    let executor = Executor::new_for_system(
      root,
      shard,
      parts,
      None,
      FatalErrorSettings::defaults(),
      &setup,
      None,
      Weak::new(),
      None,
    );
    *boundary.target.lock().unwrap() = Some(executor.system_guardian.clone());
    executor.inner.with(|s| s.lifecycle.request_end());

    executor.hand_boundary_to_pool();

    let left = boundary.remaining.load(Ordering::SeqCst);
    assert!(left > 0 && left < 200, "hand_boundary_to_pool must yield after one finite batch (remaining={left})");
    assert!(executor.has_internal_tasks(), "a follow-up ticket must be scheduled while boundary envelopes remain");
    assert!(!executor.manual.is_empty(), "the first batch of envelopes was handed to the pool");
  }

  /// #2336: when a termination callback unwinds without a catcher and the owed
  /// re-settle triggers another callback panic, the second panic is suppressed
  /// outside `Drop` (no double-panic abort) and the caller receives the first
  /// panic.
  #[test]
  fn an_unwinding_callback_preserves_first_panic_when_owed_resettle_also_panics() {
    let executor = new_executor("CallbacksUnwindDoublePanic");
    let other = executor.effective_context_id().map(|own| own.wrapping_add(1));
    let first_target = executor.function_ref("first-unwind-target", |_, _| {});
    let _nested_target = executor.function_ref("nested-unwind-target", |_, _| {});
    executor.inner.with(|s| s.lifecycle.request_end());
    let tables = Arc::downgrade(&executor.shared);
    let calls = Arc::new(AtomicUsize::new(0));
    let observed_calls = Arc::clone(&calls);
    executor.on_termination(move |_| {
      let step = observed_calls.fetch_add(1, Ordering::SeqCst);
      if step == 0 {
        if let Some(tables) = tables.upgrade() {
          let decision = tables.inner.with(|s| s.settle_decision_from(other, false, true));
          assert!(decision == TerminationSettleDecision::Idle, "the other context's settle is turned away");
        }
        panic!("first-unwind-p1");
      }
      assert!(step != 1, "second-unwind-p2");
    });

    let unwound = catch_unwind(AssertUnwindSafe(|| executor.run_termination_callbacks(&first_target)));

    let payload = unwound.expect_err("the first callback panic must reach the caller");
    assert_eq!(
      payload.downcast_ref::<&str>().copied(),
      Some("first-unwind-p1"),
      "the caller must receive the first panic even when owed re-settle also panics"
    );
    assert!(calls.load(Ordering::SeqCst) >= 2, "the owed re-settle ran and triggered the nested callback");
    assert!(executor.inner.with(|s| s.lifecycle.end().is_some()), "the owed end was settled");
  }

  /// C7 (#1224, #2209): `finish_if_ready` uses `TerminationSettleDecision` and
  /// `active_runs`, so it never finishes the system while any run is active.
  #[test]
  fn c7_finish_if_ready_waits_until_active_runs_reaches_zero() {
    let executor = new_executor("ActiveRunsFinishC7");
    let guard = InRunGuard::try_enter(&executor).expect("executor open");
    assert_eq!(executor.inner.with(|s| s.active_runs), 1);

    executor.inner.with(|s| s.lifecycle.ready_to_finish());
    executor.finish_if_ready();
    assert!(!executor.is_terminated(), "finish_if_ready must not close system while active_runs > 0");
    assert!(
      executor.inner.with(|s| s.lifecycle.is_finish_ready()),
      "finish_ready flag must remain pending until active_runs reaches 0"
    );

    let _ = guard.finish();
    assert_eq!(executor.inner.with(|s| s.active_runs), 0);

    executor.finish_if_ready();
    assert!(executor.is_terminated(), "finish_if_ready must close system once active_runs == 0");
    assert!(
      InRunGuard::try_enter(&executor).is_none(),
      "InRunGuard must refuse new runs once finish_if_ready publishes routes_closed"
    );
    assert_eq!(executor.inner.with(|s| s.active_runs), 0);
  }

  /// #2486: the drain of `terminate_and_run` does not return while the end of
  /// the system can still move on. It closes a system that is ready to close,
  /// and it waits while another context drives the end or runs an actor, since
  /// that context moves the end on when it lets go. It never waits inside a
  /// run of its own.
  #[test]
  fn the_pool_drain_waits_while_another_context_moves_the_end_on() {
    let executor = new_executor("PoolDrainEndElsewhere");
    let other = executor.effective_context_id().map(|own| own.wrapping_add(1));
    let decision = || executor.pool_drain_decision(executor.pool_drain_epoch());
    assert_eq!(decision(), PoolDrainDecision::Idle, "nothing moves the end");

    executor.inner.with(|s| s.lifecycle.ready_to_finish());
    assert_eq!(decision(), PoolDrainDecision::Redrive, "a system ready to close has not closed yet");
    executor.inner.with(|s| s.lifecycle.take_finish_ready());

    executor.inner.with(|s| s.lifecycle.begin_terminating(other));
    assert_eq!(decision(), PoolDrainDecision::WaitForWorkers, "another context drives the end");
    executor.inner.with(|s| s.lifecycle.end_terminating());

    executor.inner.with(|s| s.active_runs += 1);
    assert_eq!(decision(), PoolDrainDecision::WaitForWorkers, "a run of another context is active");
    let own_run = InRunGuard::try_enter(&executor).expect("executor open");
    assert_eq!(decision(), PoolDrainDecision::Idle, "a caller inside its own run waits for nobody");
    let _ = own_run.finish();
    executor.inner.with(|s| s.active_runs -= 1);

    assert!(executor.reservations.try_acquire());
    assert_eq!(decision(), PoolDrainDecision::WaitForWorkers, "another context has a task in hand and no run yet");
    executor.reservations.release();

    assert!(Executor::register_on_termination(&executor, || ()).is_ok());
    executor.inner.with(|s| s.lifecycle.ready_to_finish());
    executor.finish_if_ready();
    assert!(executor.is_terminated());
    assert_eq!(decision(), PoolDrainDecision::Redrive, "the next call runs the callbacks of the closed system");
    Executor::lend(&executor, |_| ());
    assert_eq!(decision(), PoolDrainDecision::Idle, "nothing is left of an ended system");
  }

  /// Asks for the end of the system, which then waits for the answer of a
  /// termination hook.
  fn end_that_waits_for_a_hook(executor: &Executor) -> ActorRef {
    let hook = executor.dead_letters();
    executor.inner.with(|s| s.termination_hooks.push(hook.clone()));
    executor.begin_termination();
    executor.settle_after_run();
    let decision = executor.pool_drain_decision(executor.pool_drain_epoch());
    assert_eq!(decision, PoolDrainDecision::Idle, "the end waits for the answer of its hook");
    hook
  }

  /// The signal of a caller that waits for the end. It looks from a thread of
  /// its own while whoever wakes it has not gone on yet.
  struct LooksWhenWoken {
    executor: sync::Weak<SharedTables>,
    decision: Mutex<Option<PoolDrainDecision>>,
  }

  impl LooksWhenWoken {
    fn asleep(executor: &Executor) -> Arc<Self> {
      let caller = Arc::new(Self { executor: Arc::downgrade(&executor.shared), decision: Mutex::new(None) });
      let signal: Arc<dyn WakeSignal> = caller.clone();
      executor.reservations().register(&signal);
      caller
    }

    fn decision(&self) -> Option<PoolDrainDecision> {
      *self.decision.lock().unwrap()
    }
  }

  impl WakeSignal for LooksWhenWoken {
    fn notify(&self) {
      let executor = self.executor.upgrade().unwrap();
      let look = move || executor.pool_drain_decision(executor.pool_drain_epoch());
      *self.decision.lock().unwrap() = Some(thread::spawn(look).join().unwrap());
    }

    fn wait(&self, _max: Duration) -> bool {
      false
    }
  }

  /// #2480: a task gives its place in the count back before its thread goes on
  /// with the end. A caller that looks in between finds the end due, also when
  /// the end could only wait for an answer before, and the task was that answer.
  #[test]
  fn a_waiting_caller_finds_the_end_due_before_the_last_task_has_settled() {
    let executor = new_executor("DueBeforeTheSettle");
    let hook = end_that_waits_for_a_hook(&executor);

    executor.system_guardian.tell(TerminationHookDone, hook);
    assert!(executor.take_one_from_boundary(), "the answer waits at the boundary");
    let answer = ManualExecutor::pop_any(&executor.manual).expect("the answer is in the list");
    let caller = LooksWhenWoken::asleep(&executor);
    executor.run_task(answer, None);
    assert_eq!(caller.decision(), Some(PoolDrainDecision::Redrive), "the answer was the last task");
  }

  /// #2480: a caller that waits for the end also waits while another call runs
  /// a termination callback. What the callback does may let the end go on: when
  /// it stops the system guardian, no hook has to answer any more. So the caller
  /// finds the end due once the callback has returned.
  #[test]
  fn a_waiting_caller_finds_the_end_due_after_a_termination_callback() {
    let executor = new_executor("DueAfterACallback");
    let reference = executor.function_ref("function", |_, _| {});
    let target = reference.clone();
    let shared = Arc::downgrade(&executor.shared);
    executor.on_termination(move |terminated| {
      if terminated == &target {
        let executor = shared.upgrade().unwrap();
        executor.stop(&executor.system_guardian);
      }
    });
    end_that_waits_for_a_hook(&executor);

    let caller = LooksWhenWoken::asleep(&executor);
    executor.stop(&reference);
    assert_eq!(caller.decision(), Some(PoolDrainDecision::Redrive), "the callback has let the end go on");
  }

  /// #2480: an envelope goes from the boundary through the hands of whoever
  /// polls it into the list, where it counts as work. A caller that waits for
  /// the end looks at these places in this order, so it still finds an
  /// envelope that another context moves on while it looks.
  #[test]
  fn a_waiting_caller_finds_the_envelope_that_another_context_polls() {
    let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "EnvelopeOnTheMove")));
    let boundary =
      Arc::new(HoldAtHooks { channel: ChannelBoundary::new(), hold: Mutex::new(None), executor: Mutex::new(None) });
    let executor = Executor::new(root, boundary.clone());
    let shared = executor.shared_arc();
    *boundary.executor.lock().unwrap() = Some(sync::Arc::downgrade(&shared));
    end_that_waits_for_a_hook(&executor);
    let decision = || executor.pool_drain_decision(executor.pool_drain_epoch());

    let target = executor.user_guardian().clone();
    boundary.post(Envelope::new(target.clone(), Message::new("on the move"), target));
    let other = sync::Arc::clone(&shared);
    *boundary.hold.lock().unwrap() = Some(Box::new(move || {
      thread::spawn(move || assert!(other.take_one_from_boundary(), "the other context polls the envelope"))
        .join()
        .unwrap();
    }));

    assert_eq!(decision(), PoolDrainDecision::WaitForWorkers, "the envelope left the boundary and counts as work");
    assert!(boundary.hold.lock().unwrap().is_none(), "the other context polled during the look");
    assert_eq!(decision(), PoolDrainDecision::DrainQueued, "the next look finds it in the list");
  }

  /// #2480: where the default dispatcher has no executor, only a caller
  /// delivers to the guardians. One that waits for the end may wait for a run
  /// that waits for such a message, so the message wakes it.
  #[test]
  fn a_message_for_a_guardian_wakes_a_waiting_caller() {
    let executor = new_executor("MessageForAGuardian");
    let signal: Arc<dyn WakeSignal> = Arc::new(CondvarSignal::new());
    let guardian = executor.user_guardian().clone();
    executor.reservations().register(&signal);
    assert!(!signal.wait(Duration::ZERO), "nothing has happened yet");

    guardian.tell("message", guardian.no_sender());
    assert!(signal.wait(Duration::ZERO), "the message wakes the caller");
  }

  /// #2480: a caller that waits for the end fires the timers of the actors, so
  /// it sleeps at most until the first one is due. A run of another context
  /// that sets an earlier one wakes it, also while other work is left.
  #[test]
  fn a_timer_that_becomes_the_first_one_wakes_a_waiting_caller() {
    struct SetsTimeout;

    impl Actor for SetsTimeout {
      fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
        let timeout = message.downcast_ref::<Duration>().expect("the test sends durations");
        context.set_receive_timeout(ReceiveTimeoutSetting::Finite(*timeout));
        Ok(())
      }
    }

    let executor = death_watch_executor_with_clock(Arc::new(ControlledClock(Mutex::new(Duration::ZERO))));
    let actors = [(); 3].map(|()| executor.try_spawn_user(Props::new(|| SetsTimeout), None).unwrap());
    executor.run_until_idle();
    assert!(executor.reservations().try_acquire(), "another context has a piece of work in hand");
    let signal: Arc<dyn WakeSignal> = Arc::new(CondvarSignal::new());
    let next_timer = || executor.time_until_next_timer().map(|left| left.as_secs());
    let wakes_the_caller = |actor: &ActorRef, seconds: u64, first: Option<u64>| {
      executor.reservations().forget(&signal);
      actor.tell(Duration::from_secs(seconds), actor.no_sender());
      executor.reservations().register(&signal);
      assert_eq!(next_timer(), first, "the caller sleeps until the first timer is due");
      Executor::lend(&executor, |executor| assert!(executor.run_one(), "a run waits"));
      signal.wait(Duration::ZERO)
    };

    let [one, two, three] = &actors;
    assert!(wakes_the_caller(one, 20, None), "it sets the only timer");
    assert!(!wakes_the_caller(two, 30, Some(20)), "it sets a later one");
    assert!(wakes_the_caller(three, 10, Some(20)), "it sets an earlier one");
    assert!(!wakes_the_caller(three, 40, Some(10)), "it puts the first one off");
    assert!(wakes_the_caller(two, 15, Some(20)), "it sets the first one of those that are left");
  }

  /// C7 (#1224, #2209): `advance_termination` and `finish_requested_fatal_shutdown`
  /// are gated by `TerminationSettleDecision` and wait until `active_runs == 0`.
  #[test]
  fn c7_advance_and_fatal_shutdown_wait_for_active_runs_zero() {
    let executor = new_executor("ActiveRunsAdvanceC7");
    let guard = InRunGuard::try_enter(&executor).expect("executor open");

    executor.begin_termination();
    executor.advance_termination();
    assert!(
      executor.inner.with(|s| s.lifecycle.end().is_none()),
      "advance_termination must not enter end stages while active_runs > 0"
    );

    executor.inner.with(|s| {
      s.lifecycle.mark_delivery_escaped();
      assert!(s.lifecycle.claim_escaped_delivery() == FatalDeliveryState::Escaped);
      s.lifecycle.request_fatal_shutdown();
    });
    executor.finish_requested_fatal_shutdown();
    assert!(
      executor.inner.with(|s| s.lifecycle.is_fatal_shutdown_requested()),
      "fatal shutdown must remain pending while active_runs > 0"
    );

    let _ = guard.finish();
    executor.settle_after_run();
    executor.finish_if_ready();
    assert!(executor.is_terminated(), "system must terminate once active_runs drops to 0");
    assert!(
      !executor.inner.with(|s| s.lifecycle.is_fatal_shutdown_requested()),
      "fatal shutdown request must be consumed when settled"
    );
  }
}

/// Regression (review of PR #2405): the actor reads as running while it
/// answers `retains_message_during_receive`, before its `receive`.
#[test]
fn an_actor_reads_as_running_while_it_answers_whether_to_retain_the_message() {
  struct AsksBeforeReceive {
    executor: Weak<SharedTables>,
    target: Arc<Mutex<Option<ActorRef>>>,
    observed: Arc<Mutex<Vec<bool>>>,
  }

  impl Actor for AsksBeforeReceive {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn retains_message_during_receive(&self) -> bool {
      let target = self.target.lock().unwrap().clone();
      if let (Some(executor), Some(target)) = (self.executor.upgrade(), target) {
        self.observed.lock().unwrap().push(executor.is_actor_terminated(&target));
      }
      true
    }
  }

  let executor = death_watch_executor();
  let target = Arc::new(Mutex::new(None));
  let observed = Arc::new(Mutex::new(Vec::new()));
  let (weak, slot, trace) = (executor.self_shared(), target.clone(), observed.clone());
  let actor = executor
    .try_spawn_user(
      Props::new(move || AsksBeforeReceive { executor: weak.clone(), target: slot.clone(), observed: trace.clone() }),
      None,
    )
    .unwrap();
  executor.run_until_idle();
  *target.lock().unwrap() = Some(actor.clone());

  actor.tell("ask", actor.clone());
  executor.run_until_idle();

  let observed = observed.lock().unwrap();
  assert!(!observed.is_empty());
  assert!(observed.iter().all(|terminated| !terminated), "{observed:?}");
}

#[test]
fn resolve_actor_ref_checks_path_uid_and_preserves_uid_on_empty_ref() {
  let mut system = ActorSystem::new("ResolveUidSpec", Arc::new(ChannelBoundary::new()));
  let live = system.actor_of_named(Props::empty(), "target").expect("spawn target");
  let live_uid = live.uid();
  assert_ne!(live_uid, 0);

  let matching = ActorPath::from_string(&format!("fraktor://ResolveUidSpec/user/target#{live_uid}")).expect("path");
  assert_eq!(system.resolve_actor_ref(&matching), live);

  let stale_uid = if live_uid == 1 { 2 } else { 1 };
  let mismatched = ActorPath::from_string(&format!("fraktor://ResolveUidSpec/user/target#{stale_uid}")).expect("path");
  let resolved_mismatched = system.resolve_actor_ref(&mismatched);
  assert_ne!(resolved_mismatched, live);
  assert_ne!(resolved_mismatched, system.dead_letters());
  assert!(resolved_mismatched.is_terminated());
  assert_eq!(resolved_mismatched.uid(), stale_uid);
  assert_eq!(resolved_mismatched.path(), mismatched);

  let missing = ActorPath::from_string("fraktor://ResolveUidSpec/user/gone#42").expect("path");
  let resolved_missing = system.resolve_actor_ref(&missing);
  assert_ne!(resolved_missing, system.dead_letters());
  assert!(resolved_missing.is_terminated());
  assert_eq!(resolved_missing.uid(), 42);
  assert_eq!(resolved_missing.path().to_serialization_format(), "fraktor://ResolveUidSpec/user/gone#42");
  system.terminate();
}

// #2607, Pekko v2.0.0 ActorRefProvider.scala:636-661, ActorRef.scala:400-420,
// dungeon/Children.scala:230-245, dungeon/FaultHandling.scala:327-328:
// resolve_actor_ref finds a child whose mailbox has closed while its parent has
// not yet processed DeathWatchNotification, and returns Empty once the parent
// removes the child's name.
#[test]
fn resolve_actor_ref_finds_stopped_child_until_parent_handles_termination() {
  struct HoldParent {
    child_tx: mpsc::Sender<ActorRef>,
    entered_tx: mpsc::Sender<()>,
    release_rx: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
  }

  impl Actor for HoldParent {
    fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let child = ctx.actor_of(Props::empty(), "child").expect("spawn child");
      self.child_tx.send(child).ok();
      Ok(())
    }

    fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
      self.entered_tx.send(()).ok();
      if let Some(rx) = self.release_rx.lock().unwrap().take() {
        rx.recv().ok();
      }
      Ok(())
    }
  }

  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("fraktor", "ResolveStoppedChild")));
  let executor = Executor::new(root, Arc::new(ChannelBoundary::new()));
  let (child_tx, child_rx) = mpsc::channel();
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let release_rx = Arc::new(Mutex::new(Some(release_rx)));
  let parent = executor
    .try_spawn_user(
      Props::new(move || HoldParent {
        child_tx: child_tx.clone(),
        entered_tx: entered_tx.clone(),
        release_rx: Arc::clone(&release_rx),
      }),
      Some("parent"),
    )
    .expect("spawn parent");
  executor.run_until_idle();
  let child = child_rx.recv().expect("child ref");
  let child_path = child.path();

  // Hold parent inside receive on a worker thread.
  parent.tell(1_u32, executor.dead_letters());
  let shared_for_parent = executor.shared_arc();
  let parent_thread = thread::spawn(move || shared_for_parent.run_until_idle());
  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("parent entered receive");

  // Stop the child while parent is busy; child closes its mailbox and sends DWN to parent.
  executor.stop(&child);
  executor.run_until_idle();
  assert!(!executor.is_live(&child), "child has closed its mailbox and is terminated");

  // While parent still holds the child's name, resolve_actor_ref must return the child itself.
  let resolved_while_held = executor.resolve_actor_ref(&child_path);
  assert_eq!(resolved_while_held, child, "lookup must find ended child while parent holds its name");
  assert!(!executor.is_live(&resolved_while_held));

  // Release parent so it processes DeathWatchNotification and removes the child's name.
  release_tx.send(()).ok();
  parent_thread.join().expect("parent thread finishes");
  executor.run_until_idle();

  let resolved_after_removal = executor.resolve_actor_ref(&child_path);
  assert_ne!(resolved_after_removal, child, "lookup must return Empty after parent removes child");
  assert!(resolved_after_removal.is_terminated());
  assert_eq!(resolved_after_removal.uid(), 0);
  executor.stop_all();
}

// #2624, Pekko v2.0.0 ActorRef.scala:833-839,918-928,958-1062:
// 1. External watch/unwatch on an actor's FunctionRef logs Warning and does not watch.
// 2. Self watch/unwatch on a FunctionRef logs Error and does not watch.
// 3. A stopped FunctionRef calling FunctionRef::watch still sends Watch, and Terminated goes to dead letters.
// 4. Stopping a FunctionRef notifies remote watchers before local watchers.
// 5. Stopping a FunctionRef drops its captured closure even while handles remain.
#[test]
fn function_ref_watch_matches_pekko_2624_rules() {
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
  use crate::kernel::actor::logging::{Error as LogError, LogEvent, Warning as LogWarning};
  use crate::kernel::event::EventClass;
  use core::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

  let mut system = ActorSystem::new("FuncRef2624", Arc::new(ChannelBoundary::new()));
  let mut other_system = ActorSystem::new("FuncRef2624Remote", Arc::new(ChannelBoundary::new()));
  let warnings = Arc::new(Mutex::new(Vec::<String>::new()));
  let errors = Arc::new(Mutex::new(Vec::<String>::new()));
  let dead_letters = Arc::new(Mutex::new(Vec::<ActorRef>::new()));

  let w_log = Arc::clone(&warnings);
  let e_log = Arc::clone(&errors);
  let dl_log = Arc::clone(&dead_letters);
  let log_listener = system.function_ref("logListener", move |_, msg: Message| {
    if let Some(w) = msg.downcast_ref::<LogWarning>().and_then(LogEvent::message) {
      w_log.lock().unwrap().push(w.to_string());
    } else if let Some(e) = msg.downcast_ref::<LogError>().and_then(LogEvent::message) {
      e_log.lock().unwrap().push(e.to_string());
    } else if let Some(dl) = msg.downcast_ref::<SuppressedDeadLetter>() {
      if let Some(t) = dl.message().downcast_ref::<Terminated>() {
        dl_log.lock().unwrap().push(t.target().clone());
      }
    }
  });
  let stream = system.event_stream();
  stream.subscribe(Some(log_listener.clone()), EventClass::of::<LogWarning>());
  stream.subscribe(Some(log_listener.clone()), EventClass::of::<LogError>());
  stream.subscribe(Some(log_listener), EventClass::of::<SuppressedDeadLetter>());

  struct HolderActor {
    dropped: Arc<AtomicBool>,
    tx: mpsc::Sender<FunctionRef>,
    held: Option<FunctionRef>,
  }
  impl Actor for HolderActor {
    fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      struct DropFlag(Arc<AtomicBool>);
      impl Drop for DropFlag {
        fn drop(&mut self) {
          self.0.store(true, AtomicOrdering::SeqCst);
        }
      }
      let flag = DropFlag(Arc::clone(&self.dropped));
      let fref = ctx.add_function_ref(move |_, _| {
        let _keep = &flag;
      });
      self.tx.send(fref.clone()).ok();
      self.held = Some(fref);
      Ok(())
    }

    fn receive(&mut self, ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
      if let Some(fref) = self.held.take() {
        ctx.remove_function_ref(&fref);
      }
      Ok(())
    }
  }

  let dropped = Arc::new(AtomicBool::new(false));
  let (tx, rx) = mpsc::channel();
  let dropped_for_actor = Arc::clone(&dropped);
  let parent = system.actor_of(Props::new(move || HolderActor {
    dropped: Arc::clone(&dropped_for_actor),
    tx: tx.clone(),
    held: None,
  }));
  let target = system.actor_of(Props::empty());
  system.run_until_idle();
  let func_ref = rx.recv().expect("function ref from parent");
  let func_actor = func_ref.as_actor_ref();
  let weak = system.downgrade();

  // 1. External watch & unwatch on actor's FunctionRef -> Warning, no watch.
  weak.watch(&func_actor, &target);
  weak.unwatch(&func_actor, &target);
  system.run_until_idle();
  assert!(
    warnings.lock().unwrap().iter().any(|m| m.contains("externally triggered watch from")),
    "expected externally triggered watch warning, got {:?}",
    warnings.lock().unwrap()
  );
  assert!(
    warnings.lock().unwrap().iter().any(|m| m.contains("externally triggered unwatch from")),
    "expected externally triggered unwatch warning, got {:?}",
    warnings.lock().unwrap()
  );

  // 2. Self watch & unwatch -> Error, no watch.
  weak.function_ref_watch(&func_ref, &func_actor);
  weak.function_ref_unwatch(&func_ref, &func_actor);
  system.run_until_idle();
  assert!(
    errors.lock().unwrap().iter().any(|m| m.contains("BUG: illegal Watch(")),
    "expected BUG: illegal Watch error, got {:?}",
    errors.lock().unwrap()
  );
  assert!(
    errors.lock().unwrap().iter().any(|m| m.contains("BUG: illegal Unwatch(")),
    "expected BUG: illegal Unwatch error, got {:?}",
    errors.lock().unwrap()
  );

  // 4. Remote watchers notified before local watchers when FunctionRef ends.
  let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let order_local = Arc::clone(&order);
  let order_remote = Arc::clone(&order);
  let local_watcher = system.function_ref("localWatcher", move |_, msg: Message| {
    if msg.downcast_ref::<Terminated>().is_some() {
      order_local.lock().unwrap().push("local");
    }
  });
  let remote_watcher = other_system.function_ref("remoteWatcher", move |_, msg: Message| {
    if msg.downcast_ref::<Terminated>().is_some() {
      order_remote.lock().unwrap().push("remote");
    }
  });
  // Register local first, then remote.
  system.watch(&local_watcher, &func_actor);
  other_system.watch(&remote_watcher, &func_actor);
  system.run_until_idle();
  other_system.run_until_idle();

  // Stop func_ref via parent while we still hold `func_ref` and `func_actor`.
  parent.tell(1_u32, system.dead_letters());
  system.run_until_idle();
  other_system.run_until_idle();
  assert_eq!(*order.lock().unwrap(), vec!["remote", "local"], "remote watchers must be told before local watchers");

  // 5. Captured closure dropped on stop even while `func_ref` handle is still alive.
  assert!(dropped.load(AtomicOrdering::SeqCst), "captured function must be dropped when FunctionRef stops");

  // 3. Stopped FunctionRef calling watch still sends Watch, and Terminated goes to dead letters.
  weak.function_ref_watch(&func_ref, &target);
  system.stop(&target);
  system.run_until_idle();
  assert!(
    dead_letters.lock().unwrap().contains(&target),
    "Terminated for target watched by stopped FunctionRef must go to dead letters"
  );

  other_system.terminate();
  system.terminate();
}

#[test]
fn foreign_system_operations_do_not_corrupt_local_counts_or_foreign_hubs() {
  let sys_a = ActorSystem::new("ForeignOwnA", Arc::new(ChannelBoundary::new()));
  let mut sys_b = ActorSystem::new("ForeignOwnB", Arc::new(ChannelBoundary::new()));

  let parent_b = sys_b.actor_of_named(Props::empty(), "parent-b").expect("parent_b");
  sys_b.run_until_idle();
  let (child_b, unstarted_b) = Executor::lend(sys_b.executor_for_test(), |exec_b| {
    let child = exec_b.spawn_named_child(&parent_b, Props::empty(), "child-b").expect("child_b");
    exec_b.run_until_idle();
    let unstarted = exec_b
      .try_spawn_child_from_weak(&parent_b, Props::empty(), Some("unstarted-b"), SupervisorStrategy::default_strategy())
      .expect("unstarted_b");
    (child, unstarted)
  });
  let fn_b = sys_b.downgrade().try_add_function_ref(&parent_b, "fn-b", |_, _| {}).expect("fn_b registered on parent_b");
  let fn_b_ref = fn_b.as_actor_ref();

  let foreign_cb_ran = Arc::new(AtomicBool::new(false));
  let foreign_cb_flag = Arc::clone(&foreign_cb_ran);
  let child_b_for_cb = child_b.clone();
  Executor::lend(sys_a.executor_for_test(), |exec_a| {
    let active_before = exec_a.user_children.active_count();
    exec_a.on_termination(move |terminated| {
      if terminated == &fn_b_ref || terminated == &child_b_for_cb {
        foreign_cb_flag.store(true, Ordering::SeqCst);
      }
    });

    assert!(!exec_a.has_entry(&child_b));
    assert!(exec_a.mailbox_of(&child_b).is_none());
    assert!(exec_a.children_of(&parent_b).is_empty());
    assert!(exec_a.child_of(&parent_b, "child-b").is_none());
    assert!(exec_a.parent_of(&child_b).is_none());
    assert!(!exec_a.is_terminating(&parent_b));
    assert!(!exec_a.stop_children_and_wait(&parent_b, WaitReason::Termination));
    assert!(!exec_a.try_remove_function_ref(&parent_b, &fn_b.as_actor_ref()));
    assert!(!exec_a.stop_function_ref(&fn_b.as_actor_ref()));
    assert!(exec_a.spawn_named_child(&parent_b, Props::empty(), "foreign-child").is_err());
    assert!(exec_a
      .try_spawn_child_from_weak(
        &parent_b,
        Props::empty(),
        Some("foreign-weak"),
        SupervisorStrategy::default_strategy(),
      )
      .is_err());

    exec_a.stop(&child_b);
    exec_a.stop_from_system(&child_b);
    exec_a.stop_from_context(&parent_b, &child_b);
    exec_a.abort_unstarted_child(&unstarted_b);
    exec_a.child_ended_under(&parent_b, &child_b);
    exec_a.register_parent_strategy(parent_b.clone(), SupervisorStrategy::stopping_strategy());

    assert_eq!(
      exec_a.user_children.active_count(),
      active_before,
      "foreign operations must not change local active_in_branch"
    );
  });

  assert!(!foreign_cb_ran.load(Ordering::SeqCst), "foreign actors must not trigger local termination callbacks");
  Executor::lend(sys_b.executor_for_test(), |exec_b| {
    assert!(exec_b.has_entry(&child_b), "foreign stop must not terminate child_b");
    assert!(exec_b.has_entry(&unstarted_b), "foreign abort must not terminate unstarted_b");
    assert!(
      parent_b.children_hub().expect("parent_b hub").contains_function_ref(&fn_b.as_actor_ref()),
      "foreign stop_function_ref must not remove fn_b"
    );
    assert!(exec_b.child_of(&parent_b, "foreign-child").is_none());
    assert!(parent_b.children_hub().expect("parent_b hub").dying_children_for_test().is_empty());
  });

  sys_b.run_until_idle();
  sys_b.terminate();
  sys_a.terminate();
}

#[test]
fn abort_unstarted_child_tears_down_leftovers_prunes_orphans_and_unwinds_safely() {
  let executor = catching_executor("P12Teardown");
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).expect("parent");
  executor.run_until_idle();
  let baseline_active = executor.user_children.active_count();

  // Create an unstarted head under `parent` and hold `parent`'s `Supervise`
  // run so `leftover_started` can start while `unstarted_head` stays unstarted.
  let unstarted_head = executor
    .try_spawn_child_from_weak(&parent, Props::empty(), Some("head"), SupervisorStrategy::default_strategy())
    .expect("unstarted head");
  let held_parent_runs = executor.manual.take_runs_of(parent.mailbox_endpoint().expect("parent mailbox"));

  executor.ensure_parent_entry(unstarted_head.clone());
  let leftover_started =
    executor.spawn_named_child(&unstarted_head, Props::empty(), "leftover-started").expect("leftover started");
  executor.run_until_idle();

  let leftover_unstarted = executor
    .try_spawn_child_from_weak(
      &unstarted_head,
      Props::empty(),
      Some("leftover-unstarted"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("leftover unstarted");

  assert!(!unstarted_head.mailbox_endpoint().expect("head mailbox").is_started());
  assert!(!leftover_unstarted.mailbox_endpoint().expect("unstarted mailbox").is_started());
  assert!(leftover_started.mailbox_endpoint().expect("started mailbox").is_started());

  let weak_head = unstarted_head.mailbox_weak();
  let weak_unstarted = leftover_unstarted.mailbox_weak();
  let weak_started = leftover_started.mailbox_weak();

  executor.abort_unstarted_child(&unstarted_head);
  assert!(
    leftover_unstarted.mailbox_endpoint().expect("unstarted mailbox").is_closed(),
    "unstarted leftover child must be aborted and closed"
  );
  assert!(!executor.has_entry(&leftover_unstarted), "aborted unstarted leftover child must be inactive");
  assert!(
    executor.has_orphaned_stopping.load(Ordering::Acquire),
    "started leftover child must be tracked in orphaned_stopping while still stopping"
  );
  assert!(executor.inner.with(|s| s.orphaned_stopping.contains_key(&leftover_started.key())));

  // Re-submit `parent`'s held `Supervise` run so `parent` drains the stale
  // `Supervise { child: unstarted_head }` message and releases its strong ref.
  for held in held_parent_runs {
    executor.manual.submit_queued(held.into_task());
  }
  executor.run_until_idle();
  assert!(
    !executor.has_orphaned_stopping.load(Ordering::Acquire),
    "orphaned_stopping must be pruned once orphaned children finish"
  );
  assert!(executor.inner.with(|s| s.orphaned_stopping.is_empty()));
  assert_eq!(
    executor.user_children.active_count(),
    baseline_active,
    "all aborted and orphaned children must decrement active_in_branch"
  );

  drop((unstarted_head, leftover_unstarted, leftover_started));
  assert!(weak_head.upgrade().is_none(), "aborted head must not retain Mailbox <-> ActorCell cycle");
  assert!(weak_unstarted.upgrade().is_none(), "aborted unstarted child must not retain cycle");
  assert!(weak_started.upgrade().is_none(), "stopped orphaned child must not retain cycle");

  // Unwind safety: without a failure catcher, a panicking termination callback
  // unwinds out of `abort_unstarted_child`, and `ActiveBranchGuard` must still
  // decrement `active_in_branch`.
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "P12Unwind")));
  let unwind_exec = Executor::new(root, Arc::new(ChannelBoundary::new()));
  let unwind_parent = unwind_exec.try_spawn_user(Props::empty(), Some("parent")).expect("unwind parent");
  unwind_exec.run_until_idle();
  let unwind_baseline = unwind_exec.user_children.active_count();

  let unwind_child = unwind_exec
    .try_spawn_child_from_weak(
      &unwind_parent,
      Props::empty(),
      Some("unwind-child"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("unwind child");
  let unwind_key = unwind_child.key();
  unwind_exec.on_termination(move |terminated| {
    assert_ne!(terminated.key(), unwind_key, "intentional termination callback unwind");
  });
  let weak_unwind = unwind_child.mailbox_weak();
  let panicked = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    unwind_exec.abort_unstarted_child(&unwind_child);
  }));
  assert!(panicked.is_err(), "termination callback panic must propagate without failure catcher");
  assert_eq!(
    unwind_exec.user_children.active_count(),
    unwind_baseline,
    "active_in_branch must still decrement when abort_unstarted_child unwinds"
  );
  drop(unwind_child);
  unwind_exec.run_until_idle();
  assert!(weak_unwind.upgrade().is_none(), "unwinding abort must not retain Mailbox <-> ActorCell cycle");
}

#[test]
fn abort_rejected_router_head_tracks_detached_routees_and_guards_active_count_on_unwind() {
  use self::pooled_ticket_test::{pooled_executor, HeldPool};
  use std::panic as std_panic;

  // Detached started routees with unexecuted pooled tickets must be recorded
  // in `orphaned_stopping` so `stop_all` / termination still gathers and
  // closes them without leaking mailbox/cell cycles or active branch counts.
  let pool = HeldPool::default();
  let executor =
    pooled_executor("RejectedRouterOrphan", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(SpinLockFactory));
  let head = executor.try_spawn_user(Props::empty(), Some("router-head")).expect("router head");
  while pool.run_next() {}
  let routee = executor.spawn_named_child(&head, Props::empty(), "routee").expect("started routee");
  let weak_head = head.mailbox_weak();
  let weak_routee = routee.mailbox_weak();
  let routee_key = routee.key();

  // Leave the routee's pooled ticket unexecuted, then abort the rejected head.
  executor.abort_rejected_router_head(&head, None);
  assert!(
    executor.has_orphaned_stopping.load(Ordering::Acquire)
      && executor.inner.with(|s| s.orphaned_stopping.contains_key(&routee_key)),
    "detached started routee must be tracked in orphaned_stopping"
  );

  executor.stop_all();
  assert!(routee.mailbox_is_closed(), "stop_all must close detached routee mailbox");
  while pool.take_ticket() {}
  drop((head, routee));
  assert_eq!(executor.user_children.active_count(), 0, "stop_all must release detached routee branch count");
  assert!(weak_head.upgrade().is_none(), "rejected router head must not retain Mailbox <-> ActorCell cycle");
  assert!(weak_routee.upgrade().is_none(), "detached routee must not retain Mailbox <-> ActorCell cycle");

  // Unwind safety: a panicking termination callback on a catcherless boundary
  // must still decrement `active_in_branch` via `ActiveBranchGuard`.
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "RejectedRouterUnwind")));
  let unwind_exec = Executor::new(root, Arc::new(ChannelBoundary::new()));
  let unwind_head = unwind_exec.try_spawn_user(Props::empty(), Some("unwind-head")).expect("unwind head");
  unwind_exec.run_until_idle();
  let head_key = unwind_head.key();
  unwind_exec.on_termination(move |terminated| {
    assert_ne!(terminated.key(), head_key, "intentional termination callback unwind");
  });
  let weak_unwind_head = unwind_head.mailbox_weak();
  let panicked = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    unwind_exec.abort_rejected_router_head(&unwind_head, None);
  }));
  assert!(panicked.is_err(), "termination callback panic must propagate without failure catcher");
  assert_eq!(
    unwind_exec.user_children.active_count(),
    0,
    "active_in_branch must still decrement when abort_rejected_router_head unwinds"
  );
  drop(unwind_head);
  unwind_exec.run_until_idle();
  assert!(weak_unwind_head.upgrade().is_none(), "unwinding rejected router abort must not retain cycle");
}

#[test]
fn gather_runs_collects_descendants_of_orphaned_stopping_routee() {
  use self::pooled_ticket_test::{pooled_executor, HeldPool};

  let pool = HeldPool::default();
  let executor =
    pooled_executor("OrphanedDescendantGather", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(SpinLockFactory));
  let head = executor.try_spawn_user(Props::empty(), Some("router-head")).expect("router head");
  while pool.run_next() {}
  let routee = executor.spawn_named_child(&head, Props::empty(), "routee").expect("routee");
  while pool.run_next() {}
  // Leave the grandchild's accepted pooled ticket unexecuted in `HeldPool`.
  let grandchild = executor.spawn_named_child(&routee, Props::empty(), "grandchild").expect("grandchild");
  let weak_head = head.mailbox_weak();
  let weak_routee = routee.mailbox_weak();
  let weak_grandchild = grandchild.mailbox_weak();

  executor.abort_rejected_router_head(&head, None);
  let (mailboxes, held) = executor.inner.with(|s| executor.collect_all_mailboxes_held(&s.orphaned_stopping));
  let grandchild_mailbox = grandchild.mailbox_endpoint().expect("grandchild mailbox");
  assert!(
    mailboxes.iter().any(|mailbox| Arc::ptr_eq(mailbox, grandchild_mailbox)),
    "collect_all_mailboxes_held must gather descendants of orphaned_stopping actors"
  );
  drop(mailboxes);
  drop(held);

  // Termination must gather the grandchild's pending pooled run into `manual`
  // even though its accepted `HeldPool` ticket was never executed.
  executor.begin_termination();
  executor.settle_attention.raise_end();
  executor.advance_end(true, false);
  assert!(
    executor.manual.has_queued_run_for(grandchild.mailbox_endpoint().expect("grandchild mailbox")),
    "gather_runs must move orphaned grandchild's pending run into the termination queue"
  );
  loop {
    let ran_manual = executor.run_one();
    let ran_pool = pool.run_next();
    if !ran_manual && !ran_pool {
      break;
    }
  }
  assert!(executor.is_terminated(), "system must terminate without hanging on orphaned descendant ticket");
  assert_eq!(executor.user_children.active_count(), 0, "all user branch actors must be accounted for");

  drop((head, routee, grandchild));
  assert!(weak_head.upgrade().is_none(), "aborted head must not retain Mailbox <-> ActorCell cycle");
  assert!(weak_routee.upgrade().is_none(), "orphaned routee must not retain Mailbox <-> ActorCell cycle");
  assert!(weak_grandchild.upgrade().is_none(), "orphaned grandchild must not retain Mailbox <-> ActorCell cycle");
}

#[test]
fn deferred_pool_failure_and_stop_releases_mailbox_endpoint_and_resources() {
  use crate::kernel::actor::supervision::ActorError;
  use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
  use crate::kernel::routing::{Resizer, Routee};

  struct FailingInitialResizer {
    called: Arc<AtomicBool>,
    resource: Arc<()>,
  }

  impl Resizer for FailingInitialResizer {
    fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
      let _ = &self.resource;
      self.called.store(true, Ordering::Release);
      Err(ActorError::message("initial resize failed"))
    }

    fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
      Ok(0)
    }
  }

  let executor = catching_executor("DeferredPoolStopRelease");
  let user_guardian = executor.user_guardian();
  let stopping_parent = executor
    .try_spawn_child_from_weak(
      user_guardian,
      Props::empty(),
      Some("parent"),
      SupervisorStrategy::one_for_one(0).with_decider(|_, _| Directive::Stop),
    )
    .expect("parent");
  executor.run_until_idle();
  let baseline_active = executor.user_children.active_count();

  let resizer_called = Arc::new(AtomicBool::new(false));
  let resizer_resource = Arc::new(());
  let weak_resizer_resource = Arc::downgrade(&resizer_resource);
  let routee_resource = Arc::new(());
  let weak_routee_resource = Arc::downgrade(&routee_resource);

  struct RouteeActor(Arc<()>);

  impl Actor for RouteeActor {
    fn receive(&mut self, _context: &mut ActorContext, _message: Message) -> Result<(), ActorError> {
      let _ = &self.0;
      Ok(())
    }
  }

  let pool_props = Props::new(move || RouteeActor(Arc::clone(&routee_resource))).with_router(
    RouterConfig::new(PoolKind::RoundRobin, 1)
      .with_resizer(FailingInitialResizer { called: Arc::clone(&resizer_called), resource: resizer_resource }),
  );

  let head = executor
    .try_spawn_child_from_weak(
      &stopping_parent,
      pool_props,
      Some("failing-pool"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("deferred pool head");
  let weak_head_mailbox = head.mailbox_weak();

  executor.run_until_idle();

  assert!(resizer_called.load(Ordering::Acquire), "initial resize must run and fail to populate DeferredPool::Retry");
  assert!(head.mailbox_is_closed(), "supervision Stop must terminate the failed router head");
  assert!(
    head.actor_node().is_some_and(|node| !node.is_active()),
    "normal termination must finalize the failed router head's ActorNode"
  );
  assert!(
    stopping_parent.children_hub().is_some_and(|hub| !hub.has_child_name("failing-pool")),
    "parent must remove the stopped router head from its ChildrenHub"
  );
  assert_eq!(
    executor.user_children.active_count(),
    baseline_active,
    "stopping the failed router head must restore active branch count"
  );

  // Advance `stopping_parent` past the retained `Failed` currentMessage
  // while keeping both `stopping_parent` and `executor` alive: normal
  // finalization (not `stop_all`) must have broken the
  // `Mailbox -> ActorNode -> DeferredPool::Retry -> PoolPlan.endpoint -> Mailbox` cycle.
  stopping_parent.tell("clear-failed-message", executor.dead_letters());
  executor.run_until_idle();
  drop(head);
  assert!(
    weak_head_mailbox.upgrade().is_none(),
    "failed-and-stopped deferred pool head must release its mailbox without a DeferredPool cycle"
  );
  assert!(
    weak_resizer_resource.upgrade().is_none(),
    "failed-and-stopped deferred pool must release resizer resources held by RoutedEndpoint"
  );
  assert!(
    weak_routee_resource.upgrade().is_none(),
    "failed-and-stopped deferred pool must release routee Props resources held by PoolPlan"
  );
}

fn queued_default_pool_system(name: &str, pool: &pooled_ticket_test::HeldPool) -> ActorSystem {
  use fraktor_actor_port::{WakeSignal, WakeSignalFactory};

  use crate::kernel::actor::actor_system::coordinated_shutdown::{
    CoordinatedShutdownConfig, CoordinatedShutdownSettings,
  };
  use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
  use crate::kernel::actor::setup::ActorSystemSetup;
  use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};

  struct ImmediateSignals;

  impl WakeSignal for ImmediateSignals {
    fn notify(&self) {}

    fn wait(&self, _max: Duration) -> bool {
      false
    }
  }

  impl WakeSignalFactory for ImmediateSignals {
    fn new_signal(&self) -> Box<dyn WakeSignal> {
      Box::new(Self)
    }
  }

  let shutdown =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(ImmediateSignals)))
    .with_setup(Dispatchers::with_defaults().with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::new(pool.clone()),
      Throughput::new(5),
    ))
    .with_setup(LoggersSetup::defaults().with_loggers(Vec::from([LoggerSpec::standard_out_logger()])))
    .with_setup(CoordinatedShutdownSettings::try_from(shutdown).expect("valid shutdown settings"));
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  while pool.run_next() {}
  system
}

#[test]
fn drain_with_pending_deferred_end_on_queued_pool_coalesces_settle_ticket() {
  use self::pooled_ticket_test::HeldPool;

  let pool = HeldPool::default();
  let mut system = queued_default_pool_system("CoalescedDeferredEnd", &pool);

  let ran = Arc::new(AtomicUsize::new(0));
  let ran_cb = Arc::clone(&ran);
  system
    .register_on_termination(move || {
      ran_cb.fetch_add(1, Ordering::SeqCst);
    })
    .expect("register termination callback");

  let end = system.terminate();
  // Drive the end on the caller thread (`on_pool_thread = false`): closes the
  // system and leaves termination callbacks + completion deferred for the
  // default pool without spinning in `Executor::drain` (#2889).
  Executor::drain(system.executor_for_test(), |executor| executor.run_end_until_idle());
  assert!(system.is_terminated(), "end drive must close the system");
  assert!(
    !system.executor_for_test().has_internal_tasks(),
    "deferred-end handoff must not enqueue dummy internal task"
  );
  assert_eq!(ran.load(Ordering::SeqCst), 0, "caller thread must not run termination callbacks inline on pooled system");
  assert!(!end.is_completed(), "termination future must wait for the pool settle ticket");
  let queued_after_first = pool.held();
  assert!(queued_after_first > 0, "deferred-end handoff must enqueue a settle ticket");

  for _ in 0..5 {
    system.run_until_idle();
  }
  assert_eq!(
    pool.held(),
    queued_after_first,
    "repeated caller drives must coalesce settle handoff instead of flooding the pool"
  );

  // Dropping queued tickets without running them must reset the pending flag so
  // a subsequent caller drive schedules a fresh settle ticket.
  while pool.take_ticket() {}
  assert_eq!(pool.held(), 0);
  system.run_until_idle();
  assert_eq!(pool.held(), 1, "dropped settle ticket must clear pending flag and allow re-scheduling");

  while pool.run_next() {}
  assert_eq!(ran.load(Ordering::SeqCst), 1, "pool ticket must run termination callback");
  assert!(end.is_completed(), "pool ticket must complete system termination");
}

#[test]
fn terminate_and_run_on_queued_default_pool_converges_without_ticket_flood() {
  use self::pooled_ticket_test::HeldPool;

  let pool = HeldPool::default();
  let mut system = queued_default_pool_system("TerminateAndRunConverges", &pool);

  let ran = Arc::new(AtomicUsize::new(0));
  let ran_cb = Arc::clone(&ran);
  system
    .register_on_termination(move || {
      ran_cb.fetch_add(1, Ordering::SeqCst);
    })
    .expect("register termination callback");

  let end = system.terminate_and_run();
  assert!(end.is_completed(), "terminate_and_run must converge on a queued manual pool");
  assert_eq!(ran.load(Ordering::SeqCst), 1, "terminate_and_run must execute termination callbacks");
  assert!(!system.executor_for_test().has_internal_tasks(), "terminate_and_run must leave no dummy internal tasks");
  assert!(pool.held() < 16, "terminate_and_run must not flood the pool queue: {}", pool.held());
}

#[test]
fn default_pool_ticket_runs_deferred_end_directly_without_rehandoff() {
  use self::pooled_ticket_test::{pooled_executor, HeldPool};
  use crate::kernel::tests::StdLockFactory;

  let pool = HeldPool::default();
  let executor =
    pooled_executor("DefaultPoolDirectCallback", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StdLockFactory));
  let _actor = executor.try_spawn_user(Props::empty(), None).expect("spawn user actor");
  while pool.run_next() {}

  let ran = Arc::new(AtomicUsize::new(0));
  let ran_cb = Arc::clone(&ran);
  Executor::register_on_termination(&executor, move || {
    ran_cb.fetch_add(1, Ordering::SeqCst);
  })
  .expect("register termination callback");

  let end = executor.termination_future();
  executor.begin_termination();
  // Drain default-slot pool tickets one by one until the ticket that closes the
  // system finishes; it must run the deferred callback directly without
  // bouncing another settle ticket onto the pool.
  let mut closed_by_ticket = false;
  while pool.held() > 0 {
    let before = pool.held();
    assert!(pool.run_next());
    if !closed_by_ticket && executor.is_terminated() {
      closed_by_ticket = true;
      assert_eq!(
        ran.load(Ordering::SeqCst),
        1,
        "default pool ticket closing the system must run termination callbacks directly without re-handoff"
      );
      assert!(end.is_completed(), "default pool ticket closing the system must complete termination directly");
      assert!(
        pool.held() < before,
        "closing ticket must not re-enqueue a settle ticket (before={before}, after={})",
        pool.held()
      );
    }
  }
  assert!(closed_by_ticket, "default pool must drive the system to termination");
  assert_eq!(ran.load(Ordering::SeqCst), 1, "termination callback must run once");
}
