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

//! "not process messages for a suspended actor" of Pekko v2.0.0's
//! `ActorModelSpec` (`actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:360`,
//! #1750), run on a dispatcher whose interceptor counts what it does.
//!
//! The original suspends and resumes the actor through
//! `InternalActorRef.suspend` and `resume(causedByFailure = null)`, internal
//! API with no public counterpart, so the case lives in the kernel and sends
//! the `Suspend` and `Resume { cause: None }` system messages those methods
//! send. The rest of `ActorModelSpec` is `crates/actor/bundle/tests/actor_model_spec.rs`.

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::thread;
use std::time::Instant;

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
};
use portable_atomic::{AtomicBool, AtomicU64, Ordering};
use spin::Mutex;

use super::MessageDispatcherInterceptor;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::scheduler::{InlineTaskExecutor, WeakScheduler};
use crate::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{
  calling_thread::ManualExecutor,
  mailbox::Mailbox,
  message_queue::UnboundedQueue,
  pool::{DispatcherPool, LazyDispatcherExecutor, LazyDispatcherPrerequisites},
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, RunLimits, SystemMessage, Throughput,
  DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use crate::kernel::executor::ActorCell;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{dilated, ChannelBoundary, CondvarSignal, NoSystem};

// Replays specs/dispatcher_interceptor.qnt traces on a system (#1750).
mod message_dispatcher_interceptor_mbt_test;

const TEST_DISPATCHER: &str = "test-dispatcher";

/// Runs each task on a thread of its own.
struct ThreadPerTask;

impl DispatcherExecutor for ThreadPerTask {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    thread::spawn(move || task.run());
    Ok(())
  }

  fn shutdown(&self) {}
}

struct ThreadPerTaskFactory;

impl DispatcherExecutorFactory for ThreadPerTaskFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPerTask)
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPerTask)
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// The `InterceptorStats` of the one actor of the test dispatcher.
#[derive(Default)]
struct Interceptor {
  actors: Mutex<Vec<ActorRef>>,
  suspensions: AtomicU64,
  resumes: AtomicU64,
  registers: AtomicU64,
  unregisters: AtomicU64,
  msgs_received: AtomicU64,
}

impl Interceptor {
  fn count(&self, actor: &ActorRef, counter: &AtomicU64) {
    let mut actors = self.actors.lock();
    if !actors.contains(actor) {
      actors.push(actor.clone());
    }
    counter.fetch_add(1, Ordering::SeqCst);
  }
}

impl MessageDispatcherInterceptor for Interceptor {
  fn register(&self, actor: &ActorRef) {
    self.count(actor, &self.registers);
  }

  fn unregister(&self, actor: &ActorRef) {
    self.count(actor, &self.unregisters);
  }

  fn dispatch(&self, receiver: &ActorRef) {
    self.count(receiver, &self.msgs_received);
  }

  fn suspend(&self, actor: &ActorRef) {
    self.count(actor, &self.suspensions);
  }

  fn resume(&self, actor: &ActorRef) {
    self.count(actor, &self.resumes);
  }
}

/// `(suspensions, resumes, registers, unregisters, msgsReceived, msgsProcessed)`.
type Counts = (u64, u64, u64, u64, u64, u64);

struct CountDown;

/// The `DispatcherActor` of the original, for `CountDown` only: it counts
/// the message as processed and counts the latch down.
struct DispatcherActor {
  processed: Arc<AtomicU64>,
  done: Mutex<mpsc::Sender<()>>,
}

impl Actor for DispatcherActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<CountDown>().is_some() {
      self.processed.fetch_add(1, Ordering::SeqCst);
      self.done.lock().send(()).expect("the test waits for the count down");
    }
    Ok(())
  }
}

fn counts(interceptor: &Interceptor, processed: &AtomicU64) -> Counts {
  (
    interceptor.suspensions.load(Ordering::SeqCst),
    interceptor.resumes.load(Ordering::SeqCst),
    interceptor.registers.load(Ordering::SeqCst),
    interceptor.unregisters.load(Ordering::SeqCst),
    interceptor.msgs_received.load(Ordering::SeqCst),
    processed.load(Ordering::SeqCst),
  )
}

/// `assertRefDefaultZero`: waits at most a second for the counts, driving
/// the system while it waits.
fn assert_counts(system: &mut ActorSystem, interceptor: &Interceptor, processed: &AtomicU64, required: Counts) {
  let deadline = Instant::now() + dilated(Duration::from_secs(1));
  while counts(interceptor, processed) != required && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(dilated(Duration::from_millis(25)));
  }
  assert_eq!(counts(interceptor, processed), required, "(susp, res, reg, unreg, recv, proc)");
}

// "A " + dispatcherType must: not process messages for a suspended actor
#[test]
fn not_process_messages_for_a_suspended_actor() {
  // `DispatcherModelSpec` and `BalancingDispatcherModelSpec` both inherit the case.
  check_not_process_messages_for_a_suspended_actor(DispatcherKind::ForkJoin, Throughput::new(5));
  check_not_process_messages_for_a_suspended_actor(DispatcherKind::Balancing, Throughput::new(1));
}

fn check_not_process_messages_for_a_suspended_actor(kind: DispatcherKind, throughput: Throughput) {
  let interceptor = Arc::new(Interceptor::default());
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: TEST_DISPATCHER.into(), kind }])
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_executor(TEST_DISPATCHER, Arc::new(ThreadPerTaskFactory), throughput)
    .with_interceptor(TEST_DISPATCHER, Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = ActorSystem::with_setup("DispatcherModelSpec", Arc::new(ChannelBoundary::new()), setup);
  let processed = Arc::new(AtomicU64::new(0));
  let (done_tx, done) = mpsc::channel();
  let done_tx = Arc::new(Mutex::new(Some(done_tx)));
  let actor_processed = Arc::clone(&processed);
  let a = system.actor_of(
    Props::new(move || DispatcherActor {
      processed: Arc::clone(&actor_processed),
      done: Mutex::new(done_tx.lock().take().expect("one instance")),
    })
    .with_dispatcher(TEST_DISPATCHER),
  );

  drop(a.send_system_message(SystemMessage::Suspend));
  let mailbox = a.mailbox_endpoint().expect("actor mailbox");
  let suspend_deadline = Instant::now() + dilated(Duration::from_secs(3));
  while !mailbox.is_suspended() && Instant::now() < suspend_deadline {
    thread::yield_now();
  }
  assert!(mailbox.is_suspended(), "actor mailbox should enter suspended state before CountDown");
  a.tell(CountDown, system.dead_letters());
  assert!(
    done.recv_timeout(dilated(Duration::from_millis(1000))).is_err(),
    "Should not process messages while suspended"
  );
  assert_counts(&mut system, &interceptor, &processed, (1, 0, 1, 0, 1, 0));

  drop(a.send_system_message(SystemMessage::Resume { cause: None }));
  assert!(
    done.recv_timeout(dilated(Duration::from_secs(3))).is_ok(),
    "Should resume processing of messages when resumed"
  );
  assert_counts(&mut system, &interceptor, &processed, (1, 1, 1, 0, 1, 1));

  system.stop(&a);
  assert_counts(&mut system, &interceptor, &processed, (1, 1, 1, 1, 1, 1));
  assert_eq!(*interceptor.actors.lock(), [a], "every count is of the actor");
}

#[test]
fn register_callback_tell_does_not_panic_on_child_spawn() {
  struct RegisterSender {
    registers: AtomicU64,
  }
  impl MessageDispatcherInterceptor for RegisterSender {
    fn register(&self, actor: &ActorRef) {
      self.registers.fetch_add(1, Ordering::SeqCst);
      actor.tell(Message::new("from-register"), actor.no_sender());
    }
  }
  struct Child {
    tx: mpsc::Sender<&'static str>,
  }
  impl Actor for Child {
    fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let _ = self.tx.send("pre_start");
      Ok(())
    }
    fn receive(&mut self, _ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
      if let Some(s) = msg.downcast_ref::<&'static str>() {
        let _ = self.tx.send(*s);
      }
      Ok(())
    }
  }
  struct Parent {
    tx: Mutex<Option<mpsc::Sender<&'static str>>>,
  }
  impl Actor for Parent {
    fn receive(&mut self, ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
      let tx = self.tx.lock().take().expect("one child");
      let _child = ctx.actor_of(Props::new(move || Child { tx: tx.clone() }).with_dispatcher(TEST_DISPATCHER), "child");
      Ok(())
    }
  }

  let interceptor = Arc::new(RegisterSender { registers: AtomicU64::new(0) });
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_executor(TEST_DISPATCHER, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_interceptor(TEST_DISPATCHER, Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = ActorSystem::with_setup("RegisterTellSpec", Arc::new(ChannelBoundary::new()), setup);
  let (tx, rx) = mpsc::channel();
  let parent = system.actor_of(Props::new(move || Parent { tx: Mutex::new(Some(tx.clone())) }));
  parent.tell(Message::new("spawn"), system.dead_letters());
  let first = rx.recv_timeout(dilated(Duration::from_secs(3))).expect("pre_start");
  let second = rx.recv_timeout(dilated(Duration::from_secs(3))).expect("from-register");
  assert_eq!((first, second), ("pre_start", "from-register"));
  assert_eq!(interceptor.registers.load(Ordering::SeqCst), 1);
  system.terminate();
}

#[test]
fn interceptor_holding_actor_ref_does_not_leak_cycle() {
  let interceptor = Arc::new(Interceptor::default());
  let weak_interceptor = Arc::downgrade(&interceptor);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_executor(TEST_DISPATCHER, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_interceptor(TEST_DISPATCHER, Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = ActorSystem::with_setup("CycleLeakSpec", Arc::new(ChannelBoundary::new()), setup);
  let processed = Arc::new(AtomicU64::new(0));
  let (done_tx, _done) = mpsc::channel();
  let done_tx = Arc::new(Mutex::new(Some(done_tx)));
  let actor_processed = Arc::clone(&processed);
  let actor = system.actor_of(
    Props::new(move || DispatcherActor {
      processed: Arc::clone(&actor_processed),
      done: Mutex::new(done_tx.lock().take().expect("one instance")),
    })
    .with_dispatcher(TEST_DISPATCHER),
  );
  system.stop(&actor);
  assert_counts(&mut system, &interceptor, &processed, (0, 0, 1, 1, 0, 0));
  drop(actor);
  system.terminate();
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  while !system.is_terminated() && Instant::now() < deadline {
    system.run_until_idle();
    thread::yield_now();
  }
  assert!(system.is_terminated(), "system should terminate");
  drop(system);
  drop(interceptor);
  let drop_deadline = Instant::now() + dilated(Duration::from_secs(3));
  while weak_interceptor.upgrade().is_some() && Instant::now() < drop_deadline {
    thread::yield_now();
  }
  assert!(weak_interceptor.upgrade().is_none(), "interceptor holding ActorRef must not leak");
}

#[test]
fn bootstrap_default_execution_context_preserves_default_interceptor() {
  let interceptor = Arc::new(Interceptor::default());
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>);
  // The logger of the internal dispatcher runs in place too, so the start needs no blocking wait.
  let mut internal_is_default = DispatchSettings::new();
  internal_is_default.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(internal_is_default)
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor::new())));
  let mut system = ActorSystem::with_setup("BootstrapInterceptorSpec", Arc::new(ChannelBoundary::new()), setup);
  let processed = Arc::new(AtomicU64::new(0));
  let (done_tx, done) = mpsc::channel();
  let done_tx = Arc::new(Mutex::new(Some(done_tx)));
  let actor_processed = Arc::clone(&processed);
  let actor = system.actor_of(Props::new(move || DispatcherActor {
    processed: Arc::clone(&actor_processed),
    done: Mutex::new(done_tx.lock().take().expect("one instance")),
  }));
  actor.tell(CountDown, system.dead_letters());
  assert!(done.recv_timeout(dilated(Duration::from_secs(3))).is_ok());
  assert!(interceptor.registers.load(Ordering::SeqCst) >= 1, "register must survive bootstrap override");
  assert!(interceptor.msgs_received.load(Ordering::SeqCst) >= 1, "dispatch must survive bootstrap override");
  system.terminate();
}

#[test]
fn dropped_bound_mailbox_without_close_still_unregisters_once() {
  #[derive(Default)]
  struct CountsOnly {
    registers: AtomicU64,
    unregisters: AtomicU64,
  }
  impl MessageDispatcherInterceptor for CountsOnly {
    fn register(&self, _actor: &ActorRef) {
      self.registers.fetch_add(1, Ordering::SeqCst);
    }
    fn unregister(&self, _actor: &ActorRef) {
      self.unregisters.fetch_add(1, Ordering::SeqCst);
    }
  }
  let interceptor = Arc::new(CountsOnly::default());
  let lazy = LazyDispatcherExecutor::intercepted(
    TEST_DISPATCHER.into(),
    Arc::new(ThreadPerTaskFactory),
    Duration::from_secs(1),
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
    Some(Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>),
  );
  let pool = DispatcherPool::with_dispatchers(vec![lazy], None, None, Box::new(|_| {}), &SpinLockFactory);
  let manual = Arc::new(ManualExecutor::<ActorCell>::new(0, None, &SpinLockFactory));
  manual.install_pool(pool, Arc::new(NoSystem));
  let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
  let refused: Arc<dyn Fn(Envelope) + Send + Sync> = Arc::new(|_| {});
  let mailbox = Arc::new(
    Mailbox::for_actor(queue, RunLimits::new(Throughput::new(5)), Arc::downgrade(&manual), refused)
      .with_pool_slot(Some(0)),
  );
  let path = ActorPath::from_string("pekko://DropUnregister").expect("valid path");
  let actor = ActorRef::for_mailbox(1, path, Arc::clone(&mailbox));
  mailbox.attach_observer(&actor);
  mailbox.observer.notify_registered();
  assert_eq!(interceptor.registers.load(Ordering::SeqCst), 1);
  assert_eq!(interceptor.unregisters.load(Ordering::SeqCst), 0);
  drop(actor);
  drop(mailbox);
  assert_eq!(interceptor.unregisters.load(Ordering::SeqCst), 1);
}

#[test]
fn concurrent_resolve_actor_ref_never_misses_dispatch_and_failed_spawn_skips_unregister() {
  struct CountingActor {
    received: Arc<AtomicU64>,
  }
  impl Actor for CountingActor {
    fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
      self.received.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }
  let interceptor = Arc::new(Interceptor::default());
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_executor(TEST_DISPATCHER, Arc::new(ThreadPerTaskFactory), Throughput::new(5))
    .with_interceptor(TEST_DISPATCHER, Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = ActorSystem::with_setup("ResolveRaceSpec", Arc::new(ChannelBoundary::new()), setup);
  let processed = Arc::new(AtomicU64::new(0));
  let weak_system = system.downgrade();
  let target_path = ActorPath::from_string("fraktor://ResolveRaceSpec/user/named-target").expect("valid path");
  let stop_flag = Arc::new(AtomicBool::new(false));
  let stop_reader = Arc::clone(&stop_flag);
  let sent_count = Arc::new(AtomicU64::new(0));
  let sent_reader = Arc::clone(&sent_count);
  let resolver = thread::spawn(move || {
    while !stop_reader.load(Ordering::Acquire) {
      let resolved = weak_system.resolve_actor_ref(&target_path);
      if resolved.mailbox_endpoint().is_some() {
        resolved.tell("ping", resolved.no_sender());
        sent_reader.fetch_add(1, Ordering::SeqCst);
        break;
      }
      thread::yield_now();
    }
  });
  let actor_processed = Arc::clone(&processed);
  let _actor = system
    .try_actor_of(
      Props::new(move || CountingActor { received: Arc::clone(&actor_processed) }).with_dispatcher(TEST_DISPATCHER),
      Some("named-target"),
    )
    .expect("named actor spawns");
  let duplicate = system.try_actor_of(
    Props::new(|| CountingActor { received: Arc::new(AtomicU64::new(0)) }).with_dispatcher(TEST_DISPATCHER),
    Some("named-target"),
  );
  assert!(duplicate.is_err(), "duplicate named spawn must fail");
  let wait_deadline = Instant::now() + dilated(Duration::from_secs(3));
  while sent_count.load(Ordering::Acquire) == 0 && Instant::now() < wait_deadline {
    thread::yield_now();
  }
  stop_flag.store(true, Ordering::Release);
  resolver.join().expect("resolver finishes");
  assert_eq!(sent_count.load(Ordering::SeqCst), 1, "resolver should resolve and send once");
  let proc_deadline = Instant::now() + dilated(Duration::from_secs(3));
  while processed.load(Ordering::SeqCst) < 1 && Instant::now() < proc_deadline {
    thread::yield_now();
  }
  assert_eq!(processed.load(Ordering::SeqCst), 1);
  assert_eq!(
    interceptor.msgs_received.load(Ordering::SeqCst),
    1,
    "dispatch must not be dropped during concurrent resolve"
  );
  assert_eq!(interceptor.registers.load(Ordering::SeqCst), 1, "failed duplicate spawn must not register");
  assert_eq!(interceptor.unregisters.load(Ordering::SeqCst), 0, "failed duplicate spawn must not unregister");
  system.terminate();
}

#[test]
fn panicking_register_still_finishes_lifecycle_so_later_close_unregisters() {
  #[derive(Default)]
  struct PanickingRegisterInterceptor {
    registers: AtomicU64,
    unregisters: AtomicU64,
  }
  impl MessageDispatcherInterceptor for PanickingRegisterInterceptor {
    fn register(&self, _actor: &ActorRef) {
      self.registers.fetch_add(1, Ordering::SeqCst);
      panic!("register hook failure");
    }
    fn unregister(&self, _actor: &ActorRef) {
      self.unregisters.fetch_add(1, Ordering::SeqCst);
    }
  }
  let interceptor = Arc::new(PanickingRegisterInterceptor::default());
  let lazy = LazyDispatcherExecutor::intercepted(
    TEST_DISPATCHER.into(),
    Arc::new(ThreadPerTaskFactory),
    Duration::from_secs(1),
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
    Some(Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>),
  );
  let pool = DispatcherPool::with_dispatchers(vec![lazy], None, None, Box::new(|_| {}), &SpinLockFactory);
  let manual = Arc::new(ManualExecutor::<ActorCell>::new(0, None, &SpinLockFactory));
  manual.install_pool(pool, Arc::new(NoSystem));
  let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
  let refused: Arc<dyn Fn(Envelope) + Send + Sync> = Arc::new(|_| {});
  let mailbox = Arc::new(
    Mailbox::for_actor(queue, RunLimits::new(Throughput::new(5)), Arc::downgrade(&manual), refused)
      .with_pool_slot(Some(0)),
  );
  let path = ActorPath::from_string("pekko://PanicRegister").expect("valid path");
  let actor = ActorRef::for_mailbox(1, path, Arc::clone(&mailbox));
  mailbox.attach_observer(&actor);

  let caught = catch_unwind(AssertUnwindSafe(|| {
    mailbox.observer.notify_registered();
  }));
  assert!(caught.is_err(), "register panic must propagate to caller");
  assert_eq!(interceptor.registers.load(Ordering::SeqCst), 1);
  assert_eq!(interceptor.unregisters.load(Ordering::SeqCst), 0);

  drop(mailbox.close());
  assert_eq!(
    interceptor.unregisters.load(Ordering::SeqCst),
    1,
    "closing mailbox after register unwind must still report unregister"
  );
}
