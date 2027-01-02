// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The places of [`unreported_failure_drop_test`](super::unreported_failure_drop_test) where the
//! kernel has caught a panic of the user and nobody hears of its value (#3992).

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;
use core::time::Duration;
use std::panic::{panic_any, resume_unwind};
use std::sync::Mutex;

use fraktor_actor_port::thread::{NewThread, ThreadFactory};
use fraktor_actor_port::{Clock, WakeSignal, WakeSignalFactory};
use portable_atomic::{AtomicBool, Ordering};

use super::pooled_ticket_test::{executor_not_started, HeldPool};
use super::unreported_failure_drop_test::{DropPanic, Faults};
use super::*;
use crate::kernel::actor::actor_ref::{next_actor_id, ActorRef, SystemRoute};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::actor::scheduler::{FnSchedulerTask, LightArrayRevolverScheduler, Scheduler, TaskExecutor};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::test_support::fsm::SyncSetStateReply;
use crate::kernel::actor::{Actor, ActorContext};
use crate::kernel::dispatch::{
  message_queue::UnboundedQueue, Dispatchers, MessageDispatcherInterceptor, RunLimits, SystemMessage, Throughput,
  DEFAULT_DISPATCHER_ID,
};
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::executor::{FunctionBoundary, ShardBoundary};
use crate::kernel::message::Message;
use crate::kernel::routing::routed_endpoint::RoutedEndpoint;
use crate::kernel::routing::scatter_gather::{ScatterGatherReply, ScatterGatherRequest};
use crate::kernel::routing::tail_chopping::TailChoppingRoutingLogic;
use crate::kernel::routing::{CustomRoutee, Resizer, RoundRobinRoutingLogic, Routee, Router};
use crate::kernel::tests::{ChannelBoundary, CondvarSignal, StdLockFactory, UnwindCatcher};

/// The text of a panic that the caller, or the log, hears of.
const HEARD: &str = "expected panic of the user";

/// Runs `body`, whose own panic has the text [`HEARD`]. Any other panic goes on.
fn heard(body: impl FnOnce()) {
  match catch_unwind(body) {
    | Ok(()) => panic!("the panic of the user has not come"),
    | Err(payload) if payload.downcast_ref::<&str>() == Some(&HEARD) => {},
    | Err(payload) => resume_unwind(payload),
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("Unreported", Arc::new(ChannelBoundary::new()))
}

fn tables_of(system: &ActorSystem) -> Arc<SharedTables> {
  system.dead_letters().system_tables().expect("the system has tables")
}

/// A handle of the user, which gets its system messages in `route`.
fn handle(system: &ActorSystem, route: impl Fn(SystemMessage) + Send + Sync + 'static) -> ActorRef {
  let id = next_actor_id();
  let path = system.dead_letters().path().root().clone();
  let path = ActorPath::from_root(path).with_child("temp").with_child(&format!("handle-{id}"));
  let route: SystemRoute = Arc::new(move |message, _| route(message));
  ActorRef::for_temporary_reply(id, path, Arc::new(FunctionBoundary::new(|_, _| {})), route)
}

/// The interceptor of a dispatcher whose `register` panics, and whose `unregister` does too.
struct Unregistering {
  mailbox: Weak<Mailbox<ActorCell>>,
  faults: Faults,
}

impl MessageDispatcherInterceptor for Unregistering {
  fn register(&self, _actor: &ActorRef) {
    // The actor ends meanwhile, so `unregister` follows this call.
    self.mailbox.upgrade().expect("the actor has a mailbox").observer.unregister();
    panic_any(HEARD);
  }

  fn unregister(&self, _actor: &ActorRef) {
    panic_any(self.faults.make());
  }
}

pub(super) fn unregister_behind_register(faults: &Faults) {
  let limits = RunLimits::new(Throughput::new(1));
  let queue = Arc::new(UnboundedQueue::new(&StdLockFactory));
  let mailbox = Arc::new(Mailbox::<ActorCell>::for_actor(queue, limits, Weak::new(), Arc::new(|_, _| {})));
  let interceptor = Unregistering { mailbox: Arc::downgrade(&mailbox), faults: faults.clone() };
  let interceptor: Arc<dyn MessageDispatcherInterceptor> = Arc::new(interceptor);
  mailbox.observer.attach(Some(Arc::downgrade(&interceptor)), &system().dead_letters());
  heard(|| mailbox.observer.notify_registered());
}

/// Two deadlines whose context has taken their expiries and does not run them any more.
pub(super) fn end_deadlines(faults: &Faults) {
  let system = system();
  let tables = tables_of(&system);
  let context = faults.executor([]);
  let taken: Arc<dyn TaskExecutor> = Arc::clone(&context) as Arc<dyn TaskExecutor>;
  let failing = faults.clone();
  let next = faults.clone();
  let expiries: [Box<dyn FnOnce() + Send>; 2] =
    [Box::new(move || panic_any(failing.make())), Box::new(move || next.notify())];
  for expire in expiries {
    assert!(tables.arm_router_deadline(Duration::ZERO, Some(&taken), expire).is_ok(), "the system takes a deadline");
  }
  context.answer([]);
  tables.end_reply_deadlines_at_termination();
}

/// Lets two handles watch `reply`, the first of which fails as it gets its notice, and ends `reply`.
fn end_watched_reply(faults: &Faults, system: &ActorSystem, reply: &ActorRef) {
  let (failing, next) = (faults.clone(), faults.clone());
  let watchers = [handle(system, move |_| panic_any(failing.make())), handle(system, move |_| next.notify())];
  for watcher in &watchers {
    let watch = SystemMessage::Watch { watchee: reply.clone(), watcher: watcher.clone() };
    assert!(reply.send_system_message(watch).is_ok(), "the reply address takes the watch");
  }
  reply.tell(Message::new("the answer"), reply.no_sender());
}

pub(super) fn end_gathered_reply(faults: &Faults) {
  let system = system();
  let tables = tables_of(&system);
  let request = Arc::new(ScatterGatherRequest::new(system.dead_letters()));
  let reply = ScatterGatherReply::start(&tables, &request, Duration::from_secs(60), String::from("worker"), "work");
  end_watched_reply(faults, &system, &reply.expect("the system runs"));
}

pub(super) fn end_tail_reply(faults: &Faults) {
  let mut system = system();
  let asked = Arc::new(Mutex::new(None));
  let address = Arc::clone(&asked);
  let routee = system.function_ref("routee", move |sender: Option<&ActorRef>, _: Message| {
    *address.lock().unwrap() = sender.cloned();
  });
  let logic = TailChoppingRoutingLogic::new(Duration::from_secs(60), Duration::from_secs(1));
  let router = Router::new(Arc::new(logic), [Routee::ActorRef(routee)].into());
  router.route(Message::new("work"), system.dead_letters(), &system.dead_letters());
  system.run_until_idle();
  let reply = asked.lock().unwrap().take().expect("the routee is asked");
  end_watched_reply(faults, &system, &reply);
}

/// A clock that panics once the test says so.
struct Breaking(AtomicBool);

impl Clock for Breaking {
  fn monotonic(&self) -> Duration {
    assert!(!self.0.load(Ordering::SeqCst), "expected panic of the clock");
    Duration::ZERO
  }
}

struct Signals;

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// Runs the first thread in place. The next one only says that it starts.
struct InPlace {
  has_started: AtomicBool,
  faults: Faults,
}

impl ThreadFactory for InPlace {
  fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread {
    if self.has_started.swap(true, Ordering::SeqCst) {
      let faults = self.faults.clone();
      return NewThread::new(String::from("next"), move |_| {
        faults.notify();
        Ok(())
      });
    }
    NewThread::new(String::from("first"), move |_| match catch_unwind(task) {
      | Err(payload) if payload.is::<DropPanic>() => resume_unwind(payload),
      | _ => Ok(()),
    })
  }
}

/// The thread of the scheduler fails, and so does the log that hears of it. A new thread follows.
pub(super) fn log_failed_driver(faults: &Faults) {
  let clock = Arc::new(Breaking(AtomicBool::new(false)));
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), clock.clone()));
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  let (failing, is_first) = (faults.clone(), AtomicBool::new(true));
  scheduler.set_timer_task_log(Arc::new(move |_| {
    if is_first.swap(false, Ordering::SeqCst) {
      panic_any(failing.make());
    }
  }));
  clock.0.store(true, Ordering::SeqCst);
  let threads = Arc::new(InPlace { has_started: AtomicBool::new(false), faults: faults.clone() });
  let started = LightArrayRevolverScheduler::start_background(&scheduler, threads, Some(&Signals));
  assert!(started.is_ok(), "the first thread starts");
}

/// Two tasks that run as `scheduler` closes. The first one fails.
fn schedule_for_the_end(faults: &Faults, scheduler: &LightArrayRevolverScheduler) {
  let (failing, next) = (faults.clone(), faults.clone());
  let executor = faults.executor([]);
  let tasks: [Box<dyn Fn() + Send + Sync>; 2] =
    [Box::new(move || panic_any(failing.make())), Box::new(move || next.notify())];
  for task in tasks {
    let task = Arc::new(FnSchedulerTask::run_on_close(task));
    let booked = scheduler.schedule_once(Duration::from_secs(60), task, Arc::clone(&executor) as Arc<dyn TaskExecutor>);
    assert!(booked.is_ok(), "the scheduler takes the task");
  }
}

pub(super) fn close_scheduler_without_log(faults: &Faults) {
  let clock = Arc::new(Breaking(AtomicBool::new(false)));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), clock);
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  schedule_for_the_end(faults, &scheduler);
  scheduler.close().expect("no tick is in progress");
}

pub(super) fn close_scheduler_behind_system(faults: &Faults) {
  let boundary = Arc::new(ChannelBoundary::new());
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(HeldPool::default()),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let executor = executor_not_started(None, "gone", &boundary, setup, Arc::new(StdLockFactory));
  let scheduler = Arc::clone(executor.scheduler.wheel().expect("the system has its own scheduler"));
  schedule_for_the_end(faults, &scheduler);
  drop(executor);
  scheduler.close().expect("no tick is in progress");
}

/// A boundary that fails as it closes.
struct Failing {
  parts: ChannelBoundary,
  faults: Faults,
}

impl ShardBoundary for Failing {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.parts.failure_catcher()
  }

  fn exit_on_fatal_error(&self) {
    self.parts.exit_on_fatal_error();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.parts.monotonic_time()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.parts.wake_signal()
  }

  fn close(&self) {
    panic_any(self.faults.make());
  }
}

pub(super) fn close_boundary(faults: &Faults) {
  let boundary = Failing { parts: ChannelBoundary::new(), faults: faults.clone() };
  let system = ActorSystem::new("Unreported", Arc::new(boundary));
  tables_of(&system).close_boundary_once();
}

/// A resizer that fails at its first look.
struct FirstLook {
  is_first: AtomicBool,
  faults: Faults,
}

impl Resizer for FirstLook {
  fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
    if self.is_first.swap(false, Ordering::SeqCst) {
      panic_any(self.faults.make());
    }
    Ok(false)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(0)
  }
}

/// Tells of each message that it gets.
struct Telling(Faults);

impl CustomRoutee for Telling {
  fn send(&self, _message: Message, _sender: ActorRef) {
    self.0.notify();
  }
}

/// A pool gives back what it holds, and its resizer fails. The pool routes the next message.
pub(super) fn return_held_messages(faults: &Faults) {
  let mut system = system();
  let head = system.actor_of(Props::new(|| Watching { watched: None }));
  system.run_until_idle();
  let mailbox = Arc::clone(head.mailbox_endpoint().expect("an actor has a mailbox"));
  let routee = Routee::Custom(Arc::new(Telling(faults.clone())));
  let router = Router::new(Arc::new(RoundRobinRoutingLogic::new()), [routee].into());
  let resizer = FirstLook { is_first: AtomicBool::new(true), faults: faults.clone() };
  let endpoint = RoutedEndpoint::new(mailbox, router, system.dead_letters()).with_resizer(Arc::new(resizer));
  endpoint.hold_until_started(&head);
  endpoint.send_message(&head, Message::new("held"), system.dead_letters());
  assert_eq!(endpoint.held_count(), 1, "the pool holds the message");
  endpoint.return_held_to_head();
  endpoint.send_message(&head, Message::new("next"), system.dead_letters());
}

/// An actor that watches `watched` as it stops, and whose snapshot and messages fail.
struct Watching {
  watched: Option<ActorRef>,
}

impl Actor for Watching {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(watched) = self.watched.take() {
      drop(context.watch(&watched));
    }
    Ok(())
  }
}

/// What `Create` carries takes the place of what the queue of the actor threw.
pub(super) fn replace_creation_failure(faults: &Faults) {
  let mut system = system();
  let actor = system.actor_of(Props::new(|| Watching { watched: None }));
  let tables = tables_of(&system);
  let mailbox = actor.mailbox_endpoint().expect("an actor has a mailbox");
  assert!(mailbox.fail_cell_creation(Box::new(faults.make())).is_none(), "the cell waits in its mailbox");
  let mut taken = TakenCell::take(mailbox).expect("nobody else has the cell");
  let failure = ActorInitializationError::from_parts(Some(actor.clone()), String::from("no queue"), None);
  tables.handle_create(&mut taken.cell, mailbox, Some(failure));
}

/// The notice to a watcher fails, and then the unwatch of an actor does. The actor fails with that.
pub(super) fn replace_stop_failure(faults: &Faults) {
  let mut system = system();
  let watched = handle(&system, |message| {
    if matches!(message, SystemMessage::Unwatch { .. }) {
      panic_any(HEARD);
    }
  });
  let actor = system.actor_of(Props::new(move || Watching { watched: Some(watched.clone()) }));
  let failing = faults.clone();
  let watcher = handle(&system, move |_| panic_any(failing.make()));
  let watch = SystemMessage::Watch { watchee: actor.clone(), watcher };
  assert!(actor.send_system_message(watch).is_ok(), "the actor takes the watch");
  system.run_until_idle();
  let tables = tables_of(&system);
  let mailbox = actor.mailbox_endpoint().expect("an actor has a mailbox");
  let mut taken = TakenCell::take(mailbox).expect("nobody else has the cell");
  tables.finish_terminate(&mut taken.cell, mailbox);
}

/// An actor of a test that fails at whatever it is asked.
struct Probed(Faults);

impl Actor for Probed {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic_any(self.0.make())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    panic_any(self.0.make())
  }
}

fn probed(faults: &Faults) -> (ActorSystem, ActorRef) {
  let mut system = system();
  let made = faults.clone();
  let actor = system.actor_of(Props::new(move || Probed(made.clone())));
  system.run_until_idle();
  (system, actor)
}

pub(super) fn take_snapshot(faults: &Faults) {
  let (system, actor) = probed(faults);
  let mailbox = actor.mailbox_endpoint().expect("an actor has a mailbox");
  let taken = TakenCell::take(mailbox).expect("nobody else has the cell");
  assert!(tables_of(&system).caught_probe_snapshot(&taken.cell).is_none(), "the test reads no snapshot");
}

pub(super) fn set_state(faults: &Faults) {
  let (system, actor) = probed(faults);
  let reply = LockCell::new(SpinLockFactory.new_lock(), "test::reply", SyncSetStateReply::Unprocessed);
  let ack = portable_atomic::AtomicBool::new(true);
  let settled =
    tables_of(&system).receive_sync_set_state(&actor, &ack, Message::new("the next state"), Arc::new(reply));
  assert!(settled.is_err(), "the caller hears that the machine has failed");
}
