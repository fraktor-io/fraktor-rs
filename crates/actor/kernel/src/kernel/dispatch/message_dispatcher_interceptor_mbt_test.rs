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

//! #1750: replays `crates/actor/kernel/specs/impl/dispatcher_interceptor_impl.qnt`
//! traces (written by scripts/quint_run_fixtures.py) on a system whose
//! dispatchers hold every task until the replay runs them. Each action of a
//! run is done on one actor of an intercepted dispatcher, including the
//! intermediate states `installCell`, `enterRegister`, `exitRegister`,
//! `deliverStart` (`inFlight = 1`), `deliverFinish`, and `dropMailbox`.

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::{mem, time::Duration};
use std::{sync::mpsc, thread};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
};
use portable_atomic::{AtomicBool, AtomicU64, Ordering};
use serde::Deserialize;
use spin::Mutex;

use super::super::MessageDispatcherInterceptor;
use crate::kernel::tests::NoSystem;
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings,
    actor_system::ActorSystem,
    logging::{LoggerSpec, LoggersSetup},
    scheduler::WeakScheduler,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    calling_thread::ManualExecutor,
    mailbox::Mailbox,
    message_queue::UnboundedQueue,
    pool::{DispatcherPool, LazyDispatcherExecutor, LazyDispatcherPrerequisites},
    DispatcherPrerequisites, Dispatchers, RunLimits, SystemMessage, Throughput, DEFAULT_DISPATCHER_ID,
  },
  executor::ActorCell,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory, Weak},
  tests::{dilated, ChannelBoundary, CondvarSignal},
};

const TEST_DISPATCHER: &str = "test-dispatcher";

#[derive(Deserialize, PartialEq, Debug, Clone)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  suspend_count: i64,
  queued: i64,
  in_flight: i64,
  registers: i64,
  unregisters: i64,
  received: i64,
  processed: i64,
  suspensions: i64,
  resumes: i64,
  bad_empty_cell: bool,
  bad_unregister_order: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  suspended_actor_test: Vec<State>,
  nested_suspend_test: Vec<State>,
  processes_what_it_receives_test: Vec<State>,
  double_stop_test: Vec<State>,
  send_after_stop_test: Vec<State>,
  reentrant_register_send_test: Vec<State>,
  drop_unclosed_mailbox_test: Vec<State>,
  close_during_register_test: Vec<State>,
  close_before_register_test: Vec<State>,
  failed_spawn_close_test: Vec<State>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<State>); 10] {
    [
      ("suspendedActorTest", self.suspended_actor_test),
      ("nestedSuspendTest", self.nested_suspend_test),
      ("processesWhatItReceivesTest", self.processes_what_it_receives_test),
      ("doubleStopTest", self.double_stop_test),
      ("sendAfterStopTest", self.send_after_stop_test),
      ("reentrantRegisterSendTest", self.reentrant_register_send_test),
      ("dropUnclosedMailboxTest", self.drop_unclosed_mailbox_test),
      ("closeDuringRegisterTest", self.close_during_register_test),
      ("closeBeforeRegisterTest", self.close_before_register_test),
      ("failedSpawnCloseTest", self.failed_spawn_close_test),
    ]
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DoubleUnregister {
  double_unregister_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SkipSuspended {
  skip_suspended_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProcessWhileSuspended {
  process_while_suspended_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RegisterBeforeCell {
  register_before_cell_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DropSkipsUnregister {
  drop_skips_unregister_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UnregisterDuringRegister {
  unregister_during_register_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FailedSpawnUnregisters {
  failed_spawn_unregisters_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CloseBeforeRegisterSkipsUnregister {
  close_before_register_skips_unregister_test: Vec<State>,
}

type Task = Runnable;

#[derive(Default)]
struct Held {
  tasks: Mutex<Vec<Task>>,
}

impl Held {
  fn run_until_idle(&self, system: &mut ActorSystem) {
    loop {
      system.run_until_idle();
      let tasks = mem::take(&mut *self.tasks.lock());
      if tasks.is_empty() {
        return;
      }
      tasks.into_iter().for_each(Runnable::run);
    }
  }

  fn drain_tasks(&self) -> Vec<Task> {
    mem::take(&mut *self.tasks.lock())
  }

  /// Runs what waits now and leaves what that brings: right after `actor_of`
  /// it is the turn of `/user`, which starts the actor and registers it.
  fn run_turn_of_user(&self) {
    self.drain_tasks().into_iter().for_each(Runnable::run);
  }
}

struct HeldExecutor(Arc<Held>);

impl DispatcherExecutor for HeldExecutor {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.0.tasks.lock().push(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

struct HeldFactory(Arc<Held>);

impl DispatcherExecutorFactory for HeldFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(HeldExecutor(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(HeldExecutor(Arc::clone(&self.0)))
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

#[derive(Default)]
struct Counts {
  registers: AtomicU64,
  unregisters: AtomicU64,
  received: AtomicU64,
  processed: AtomicU64,
  in_flight: AtomicU64,
  suspensions: AtomicU64,
  resumes: AtomicU64,
  in_register: AtomicBool,
  registered_without_cell: AtomicBool,
  bad_empty_cell: AtomicBool,
  bad_unregister_order: AtomicBool,
}

enum RegisterCmd {
  Tell,
  Exit,
}

struct RegisterGate {
  entered_tx: mpsc::Sender<ActorRef>,
  cmd_rx: Mutex<mpsc::Receiver<RegisterCmd>>,
  done_tx: mpsc::Sender<()>,
}

struct Interceptor {
  counts: Arc<Counts>,
  register_gate: Option<Arc<RegisterGate>>,
}

impl MessageDispatcherInterceptor for Interceptor {
  fn register(&self, actor: &ActorRef) {
    self.counts.in_register.store(true, Ordering::SeqCst);
    self.counts.registers.fetch_add(1, Ordering::SeqCst);
    if actor.mailbox_endpoint().is_some_and(|m| !m.has_cell()) {
      self.counts.registered_without_cell.store(true, Ordering::SeqCst);
    }
    if let Some(gate) = &self.register_gate {
      let _ = gate.entered_tx.send(actor.clone());
      while let Ok(cmd) = gate.cmd_rx.lock().recv() {
        match cmd {
          | RegisterCmd::Tell => {
            actor.tell("message", actor.no_sender());
            let _ = gate.done_tx.send(());
          },
          | RegisterCmd::Exit => break,
        }
      }
    }
    self.counts.in_register.store(false, Ordering::SeqCst);
  }

  fn unregister(&self, _actor: &ActorRef) {
    if self.counts.in_register.load(Ordering::SeqCst) {
      self.counts.bad_unregister_order.store(true, Ordering::SeqCst);
    }
    self.counts.unregisters.fetch_add(1, Ordering::SeqCst);
  }

  fn dispatch(&self, _receiver: &ActorRef) {
    self.counts.received.fetch_add(1, Ordering::SeqCst);
  }

  fn suspend(&self, _actor: &ActorRef) {
    self.counts.suspensions.fetch_add(1, Ordering::SeqCst);
  }

  fn resume(&self, _actor: &ActorRef) {
    self.counts.resumes.fetch_add(1, Ordering::SeqCst);
  }
}

struct GatedCounter {
  counts: Arc<Counts>,
  entered: mpsc::Sender<()>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
  finished: mpsc::Sender<()>,
}

impl Actor for GatedCounter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.counts.in_flight.fetch_add(1, Ordering::SeqCst);
    let _ = self.entered.send(());
    let _ = self.release.lock().recv();
    self.counts.in_flight.fetch_sub(1, Ordering::SeqCst);
    self.counts.processed.fetch_add(1, Ordering::SeqCst);
    let _ = self.finished.send(());
    Ok(())
  }
}

fn count(counter: &AtomicU64) -> i64 {
  i64::try_from(counter.load(Ordering::SeqCst)).expect("a small count")
}

#[derive(Debug)]
struct Divergence {
  expected: State,
  seen: State,
}

fn observe(action: &str, actor: Option<&ActorRef>, counts: &Counts) -> State {
  let mailbox = actor.and_then(ActorRef::mailbox_endpoint);
  State {
    action: String::from(action),
    suspend_count: mailbox.map_or(0, |m| i64::try_from(m.suspend_count()).expect("a small count")),
    queued: mailbox.map_or(0, |m| i64::try_from(m.number_of_messages()).expect("a small count")),
    in_flight: count(&counts.in_flight),
    registers: count(&counts.registers),
    unregisters: count(&counts.unregisters),
    received: count(&counts.received),
    processed: count(&counts.processed),
    suspensions: count(&counts.suspensions),
    resumes: count(&counts.resumes),
    bad_empty_cell: counts.bad_empty_cell.load(Ordering::SeqCst),
    bad_unregister_order: counts.bad_unregister_order.load(Ordering::SeqCst),
  }
}

fn has_reentrant_register_send(states: &[State]) -> bool {
  let mut in_register = false;
  for state in states {
    if state.action == "enterRegister" {
      in_register = true;
    } else if state.action == "exitRegister" {
      in_register = false;
    } else if in_register && (state.action == "send" || state.action == "stop") {
      return true;
    }
  }
  false
}

fn await_or_join_worker(
  handle: thread::JoinHandle<()>,
  entered_rx: &mpsc::Receiver<()>,
  release_tx: &mpsc::Sender<()>,
  release_rx: &Arc<Mutex<mpsc::Receiver<()>>>,
  finished_rx: &mpsc::Receiver<()>,
  counts: &Counts,
  timeout: Duration,
) -> Option<thread::JoinHandle<()>> {
  if entered_rx.recv_timeout(timeout).is_ok() {
    return Some(handle);
  }
  let _ = release_tx.send(());
  if handle.join().is_err() {
    counts.bad_empty_cell.store(true, Ordering::SeqCst);
  }
  while release_rx.lock().try_recv().is_ok() {}
  while entered_rx.try_recv().is_ok() {}
  while finished_rx.try_recv().is_ok() {}
  None
}

fn finish_in_flight(
  in_flight_thread: &mut Option<thread::JoinHandle<()>>,
  release_tx: &mpsc::Sender<()>,
  spawn_thread: &mut Option<thread::JoinHandle<(ActorSystem, ActorRef)>>,
  reg_cmd_tx: Option<&mpsc::Sender<RegisterCmd>>,
) {
  if let Some(handle) = in_flight_thread.take() {
    let _ = release_tx.send(());
    let _ = handle.join();
  }
  if let Some(handle) = spawn_thread.take() {
    if let Some(tx) = reg_cmd_tx {
      let _ = tx.send(RegisterCmd::Exit);
    }
    let _ = handle.join();
  }
}

fn divergence_drop_unclosed_mailbox(states: &[State]) -> Option<Divergence> {
  let counts = Arc::new(Counts::default());
  let held = Arc::new(Held::default());
  let interceptor: Arc<dyn MessageDispatcherInterceptor> =
    Arc::new(Interceptor { counts: Arc::clone(&counts), register_gate: None });
  let lazy = LazyDispatcherExecutor::intercepted(
    TEST_DISPATCHER.into(),
    Arc::new(HeldFactory(Arc::clone(&held))),
    Duration::from_secs(1),
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
    Some(Arc::clone(&interceptor)),
  );
  let pool = DispatcherPool::with_dispatchers(vec![Arc::clone(&lazy)], None, None, Box::new(|_| {}), &SpinLockFactory);
  let mut manual = Some(Arc::new(ManualExecutor::<ActorCell>::new(0, None, &SpinLockFactory)));
  manual.as_ref().expect("manual").install_pool(pool, Arc::new(NoSystem));
  let mut actor: Option<ActorRef> = None;
  let mut mailbox: Option<Arc<Mailbox<ActorCell>>> = None;

  for state in states {
    match state.action.as_str() {
      | "init" | "initDropSkipsUnregister" | "installCell" | "exitRegister" => {},
      | "enterRegister" => {
        let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
        let refused: Arc<dyn Fn(Envelope) + Send + Sync> = Arc::new(|_| {});
        let mb = Arc::new(
          Mailbox::for_actor(
            queue,
            RunLimits::new(Throughput::new(1)),
            Arc::downgrade(manual.as_ref().expect("manual")),
            refused,
          )
          .with_pool_slot(Some(0)),
        );
        let path = ActorPath::from_string("pekko://DropUnclosedMbt").expect("valid path");
        let a = ActorRef::for_mailbox(1, path, Arc::clone(&mb));
        mb.attach_observer(&a);
        mb.observer.notify_registered();
        actor = Some(a);
        mailbox = Some(mb);
      },
      | "send" => {
        let a = actor.as_ref().expect("bound actor");
        a.tell("message", a.no_sender());
      },
      | "dropMailbox" => {
        let mb = mailbox.take().expect("unclosed mailbox");
        assert!(!mb.is_closed(), "dropMailbox must drop without Mailbox::close()");
        drop(actor.take());
        drop(mb);
        drop(held.drain_tasks());
        drop(manual.take());
      },
      | other => panic!("unexpected drop-unclosed-mailbox action {other}"),
    }
    let seen = observe(&state.action, actor.as_ref(), &counts);
    if &seen != state {
      drop(lazy);
      drop(interceptor);
      return Some(Divergence { expected: state.clone(), seen });
    }
  }
  drop(lazy);
  drop(interceptor);
  None
}

fn stops_before_register(states: &[State]) -> bool {
  for state in states {
    if state.action == "enterRegister" {
      return false;
    }
    if state.action == "stop" {
      return true;
    }
  }
  false
}

fn divergence_close_before_register(states: &[State]) -> Option<Divergence> {
  let counts = Arc::new(Counts::default());
  let held = Arc::new(Held::default());
  let (reg_entered_tx, reg_entered_rx) = mpsc::channel();
  let (reg_cmd_tx, reg_cmd_rx) = mpsc::channel();
  let (reg_done_tx, _reg_done_rx) = mpsc::channel();
  let register_gate =
    Some(Arc::new(RegisterGate { entered_tx: reg_entered_tx, cmd_rx: Mutex::new(reg_cmd_rx), done_tx: reg_done_tx }));
  let interceptor: Arc<dyn MessageDispatcherInterceptor> =
    Arc::new(Interceptor { counts: Arc::clone(&counts), register_gate });
  let lazy = LazyDispatcherExecutor::intercepted(
    TEST_DISPATCHER.into(),
    Arc::new(HeldFactory(Arc::clone(&held))),
    Duration::from_secs(1),
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory },
    Some(Arc::clone(&interceptor)),
  );
  let pool = DispatcherPool::with_dispatchers(vec![Arc::clone(&lazy)], None, None, Box::new(|_| {}), &SpinLockFactory);
  let manual = Arc::new(ManualExecutor::<ActorCell>::new(0, None, &SpinLockFactory));
  manual.install_pool(pool, Arc::new(NoSystem));
  let mut actor: Option<ActorRef> = None;
  let mut mailbox: Option<Arc<Mailbox<ActorCell>>> = None;
  let mut reg_thread: Option<thread::JoinHandle<()>> = None;

  for state in states {
    match state.action.as_str() {
      | "init" | "initFailedSpawnUnregisters" | "initCloseBeforeRegisterSkipsUnregister" => {},
      | "installCell" => {
        let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
        let refused: Arc<dyn Fn(Envelope) + Send + Sync> = Arc::new(|_| {});
        let mb = Arc::new(
          Mailbox::for_actor(queue, RunLimits::new(Throughput::new(1)), Arc::downgrade(&manual), refused)
            .with_pool_slot(Some(0)),
        );
        let path = ActorPath::from_string("pekko://CloseBeforeRegisterMbt").expect("valid path");
        let a = ActorRef::for_mailbox(1, path, Arc::clone(&mb));
        mb.attach_observer(&a);
        actor = Some(a);
        mailbox = Some(mb);
      },
      | "stop" => {
        drop(mailbox.as_ref().expect("attached mailbox").close());
      },
      | "enterRegister" => {
        let mb = Arc::clone(mailbox.as_ref().expect("attached mailbox"));
        let handle = thread::spawn(move || {
          mb.observer.notify_registered();
        });
        let _ = reg_entered_rx.recv_timeout(dilated(Duration::from_secs(3))).expect("register entered");
        reg_thread = Some(handle);
      },
      | "exitRegister" => {
        reg_cmd_tx.send(RegisterCmd::Exit).expect("exit register");
        if let Some(handle) = reg_thread.take() {
          handle.join().expect("notify_registered finishes");
        }
      },
      | other => panic!("unexpected close-before-register action {other}"),
    }
    let seen = observe(&state.action, actor.as_ref(), &counts);
    if &seen != state {
      if let Some(handle) = reg_thread.take() {
        let _ = reg_cmd_tx.send(RegisterCmd::Exit);
        let _ = handle.join();
      }
      drop(actor);
      drop(mailbox);
      drop(held.drain_tasks());
      drop(manual);
      drop(lazy);
      drop(interceptor);
      return Some(Divergence { expected: state.clone(), seen });
    }
  }
  drop(actor);
  drop(mailbox);
  drop(held.drain_tasks());
  drop(manual);
  drop(lazy);
  drop(interceptor);
  None
}

/// The drop of a system waits no longer than this for the runs that the held
/// dispatcher never starts.
fn short_close() -> CoordinatedShutdownSettings {
  CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(Duration::from_millis(50))
}

fn divergence(states: &[State]) -> Option<Divergence> {
  if states.iter().any(|s| s.action == "dropMailbox") {
    return divergence_drop_unclosed_mailbox(states);
  }
  if stops_before_register(states) {
    return divergence_close_before_register(states);
  }
  let held = Arc::new(Held::default());
  let counts = Arc::new(Counts::default());
  let reentrant_register = has_reentrant_register_send(states);
  let (reg_entered_tx, reg_entered_rx) = mpsc::channel();
  let (reg_cmd_tx, reg_cmd_rx) = mpsc::channel();
  let (reg_done_tx, reg_done_rx) = mpsc::channel();
  let register_gate = reentrant_register.then(|| {
    Arc::new(RegisterGate { entered_tx: reg_entered_tx, cmd_rx: Mutex::new(reg_cmd_rx), done_tx: reg_done_tx })
  });
  let interceptor: Arc<dyn MessageDispatcherInterceptor> =
    Arc::new(Interceptor { counts: Arc::clone(&counts), register_gate });
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(HeldFactory(Arc::clone(&held))), Throughput::new(1))
    .with_executor(TEST_DISPATCHER, Arc::new(HeldFactory(Arc::clone(&held))), Throughput::new(1))
    .with_interceptor(TEST_DISPATCHER, Arc::clone(&interceptor));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(short_close())
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = Some(ActorSystem::with_setup("DispatcherInterceptorMBT", Arc::new(ChannelBoundary::new()), setup));
  held.run_until_idle(system.as_mut().expect("system"));

  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let (finished_tx, finished_rx) = mpsc::channel();
  let release_rx = Arc::new(Mutex::new(release_rx));
  let mut actor: Option<ActorRef> = None;
  let mut in_flight_thread: Option<thread::JoinHandle<()>> = None;
  let mut spawn_thread: Option<thread::JoinHandle<(ActorSystem, ActorRef)>> = None;

  for state in states {
    match state.action.as_str() {
      | "init"
      | "initDoubleUnregister"
      | "initSkipSuspended"
      | "initProcessWhileSuspended"
      | "initRegisterBeforeCell"
      | "initDropSkipsUnregister"
      | "initUnregisterDuringRegister"
      | "installCell" => {},
      | "enterRegister" => {
        let counted = Arc::clone(&counts);
        let entered = entered_tx.clone();
        let release = Arc::clone(&release_rx);
        let finished = finished_tx.clone();
        let props = Props::new(move || GatedCounter {
          counts: Arc::clone(&counted),
          entered: entered.clone(),
          release: Arc::clone(&release),
          finished: finished.clone(),
        })
        .with_dispatcher(TEST_DISPATCHER);
        if reentrant_register {
          let mut owned_system = system.take().expect("system for reentrant register");
          let threads = Arc::clone(&held);
          let handle = thread::spawn(move || {
            let spawned = owned_system.actor_of(props);
            threads.run_turn_of_user();
            (owned_system, spawned)
          });
          let registered = reg_entered_rx.recv_timeout(dilated(Duration::from_secs(3))).expect("register entered");
          actor = Some(registered);
          spawn_thread = Some(handle);
        } else {
          actor = Some(system.as_mut().expect("system").actor_of(props));
          held.run_turn_of_user();
        }
      },
      | "exitRegister" => {
        if let Some(handle) = spawn_thread.take() {
          reg_cmd_tx.send(RegisterCmd::Exit).expect("exit register");
          let (returned_system, returned_actor) = handle.join().expect("actor_of finishes");
          system = Some(returned_system);
          actor = Some(returned_actor);
        }
        let sys = system.as_mut().expect("system");
        let mailbox = actor.as_ref().and_then(ActorRef::mailbox_endpoint);
        if mailbox.is_some_and(|m| m.number_of_messages() == 0) {
          held.run_until_idle(sys);
        } else {
          sys.run_until_idle();
        }
      },
      | "send" => {
        if spawn_thread.is_some() {
          reg_cmd_tx.send(RegisterCmd::Tell).expect("reentrant tell from register");
          reg_done_rx.recv_timeout(dilated(Duration::from_secs(3))).expect("reentrant tell completes");
        } else {
          let sys = system.as_ref().expect("system");
          actor.as_ref().expect("a spawned actor").tell("message", sys.dead_letters());
        }
      },
      | "deliverStart" => {
        if let Some(sys) = system.as_mut() {
          sys.run_until_idle();
        }
        let missing_cell = counts.registered_without_cell.load(Ordering::SeqCst)
          || actor.as_ref().and_then(ActorRef::mailbox_endpoint).is_some_and(|m| !m.has_cell() && !m.is_closed());
        if missing_cell {
          counts.bad_empty_cell.store(true, Ordering::SeqCst);
        }
        let held_worker = Arc::clone(&held);
        let handle = thread::spawn(move || loop {
          let tasks = held_worker.drain_tasks();
          if tasks.is_empty() {
            break;
          }
          for task in tasks {
            task.run();
          }
        });
        in_flight_thread = await_or_join_worker(
          handle,
          &entered_rx,
          &release_tx,
          &release_rx,
          &finished_rx,
          &counts,
          dilated(Duration::from_millis(500)),
        );
      },
      | "deliverFinish" => {
        let _ = release_tx.send(());
        finished_rx.recv_timeout(dilated(Duration::from_secs(3))).expect("in-flight message finishes");
        if let Some(handle) = in_flight_thread.take() {
          handle.join().expect("worker thread finishes");
        }
      },
      | "suspend" => {
        drop(actor.as_ref().expect("a spawned actor").send_system_message(SystemMessage::Suspend));
        held.run_until_idle(system.as_mut().expect("system"));
      },
      | "resume" => {
        drop(actor.as_ref().expect("a spawned actor").send_system_message(SystemMessage::Resume { cause: None }));
        let tasks = held.drain_tasks();
        let handle = thread::spawn(move || {
          for task in tasks {
            task.run();
          }
        });
        in_flight_thread = await_or_join_worker(
          handle,
          &entered_rx,
          &release_tx,
          &release_rx,
          &finished_rx,
          &counts,
          dilated(Duration::from_millis(200)),
        );
      },
      | "stop" => {
        if spawn_thread.is_some() {
          let mailbox = actor.as_ref().expect("a spawned actor").mailbox_endpoint().expect("mailbox");
          drop(mailbox.close());
          assert!(mailbox.is_closed(), "stop during register must close mailbox");
        } else {
          let sys = system.as_mut().expect("system");
          sys.stop(actor.as_ref().expect("a spawned actor"));
          held.run_until_idle(sys);
        }
      },
      | "dropMailbox" => {
        drop(actor.take());
        drop(system.take());
        drop(held.drain_tasks());
      },
      | other => panic!("the replay has no action {other}"),
    }
    let seen = observe(&state.action, actor.as_ref(), &counts);
    if &seen != state {
      finish_in_flight(
        &mut in_flight_thread,
        &release_tx,
        &mut spawn_thread,
        reentrant_register.then_some(&reg_cmd_tx),
      );
      drop(interceptor);
      return Some(Divergence { expected: state.clone(), seen });
    }
  }
  finish_in_flight(&mut in_flight_thread, &release_tx, &mut spawn_thread, reentrant_register.then_some(&reg_cmd_tx));
  drop(interceptor);
  None
}

#[test]
fn dispatcher_interceptor_replays_on_the_system() {
  let traces = itf::from_str::<Traces>(include_str!("../../../../bundle/tests/dispatcher_interceptor_traces.json"))
    .expect("decode the dispatcher interceptor traces");
  for (name, states) in traces.runs() {
    if let Some(divergence) = divergence(&states) {
      panic!("{name}: {divergence:?}");
    }
  }
}

#[test]
fn dispatcher_interceptor_replay_rejects_each_broken_mode() {
  let double_unregister = itf::from_str::<DoubleUnregister>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_double_unregister_traces.json"
  ))
  .expect("decode the doubleUnregister traces");
  let skip_suspended = itf::from_str::<SkipSuspended>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_skip_suspended_traces.json"
  ))
  .expect("decode the skipSuspended traces");
  let process_while_suspended = itf::from_str::<ProcessWhileSuspended>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_process_while_suspended_traces.json"
  ))
  .expect("decode the processWhileSuspended traces");
  let register_before_cell = itf::from_str::<RegisterBeforeCell>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_register_before_cell_traces.json"
  ))
  .expect("decode the registerBeforeCell traces");
  let drop_skips_unregister = itf::from_str::<DropSkipsUnregister>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_drop_skips_unregister_traces.json"
  ))
  .expect("decode the dropSkipsUnregister traces");
  let unregister_during_register = itf::from_str::<UnregisterDuringRegister>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_unregister_during_register_traces.json"
  ))
  .expect("decode the unregisterDuringRegister traces");
  let failed_spawn_unregisters = itf::from_str::<FailedSpawnUnregisters>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_failed_spawn_unregisters_traces.json"
  ))
  .expect("decode the failedSpawnUnregisters traces");
  let close_before_register_skips_unregister = itf::from_str::<CloseBeforeRegisterSkipsUnregister>(include_str!(
    "../../../../bundle/tests/dispatcher_interceptor_close_before_register_skips_unregister_traces.json"
  ))
  .expect("decode the closeBeforeRegisterSkipsUnregister traces");

  let parted = divergence(&double_unregister.double_unregister_test).expect("doubleUnregister parts");
  assert_eq!(parted.expected.action, "stop", "{parted:?}");
  assert_eq!((parted.expected.unregisters, parted.seen.unregisters), (2, 1), "{parted:?}");

  let parted = divergence(&skip_suspended.skip_suspended_test).expect("skipSuspended parts");
  assert_eq!(parted.expected.action, "send", "{parted:?}");
  assert_eq!((parted.expected.received, parted.seen.received), (0, 1), "{parted:?}");

  let parted = divergence(&process_while_suspended.process_while_suspended_test).expect("processWhileSuspended parts");
  assert_eq!(parted.expected.action, "deliverStart", "{parted:?}");
  assert_eq!((parted.expected.in_flight, parted.seen.in_flight), (1, 0), "{parted:?}");
  assert_eq!((parted.expected.queued, parted.seen.queued), (0, 1), "{parted:?}");

  let parted = divergence(&register_before_cell.register_before_cell_test).expect("registerBeforeCell parts");
  assert_eq!(parted.expected.action, "deliverStart", "{parted:?}");
  assert_eq!((parted.expected.bad_empty_cell, parted.seen.bad_empty_cell), (true, false), "{parted:?}");

  let parted = divergence(&drop_skips_unregister.drop_skips_unregister_test).expect("dropSkipsUnregister parts");
  assert_eq!(parted.expected.action, "dropMailbox", "{parted:?}");
  assert_eq!((parted.expected.unregisters, parted.seen.unregisters), (0, 1), "{parted:?}");

  let parted =
    divergence(&unregister_during_register.unregister_during_register_test).expect("unregisterDuringRegister parts");
  assert_eq!(parted.expected.action, "stop", "{parted:?}");
  assert_eq!((parted.expected.unregisters, parted.seen.unregisters), (1, 0), "{parted:?}");
  assert_eq!((parted.expected.bad_unregister_order, parted.seen.bad_unregister_order), (true, false), "{parted:?}");

  let parted =
    divergence(&failed_spawn_unregisters.failed_spawn_unregisters_test).expect("failedSpawnUnregisters parts");
  assert_eq!(parted.expected.action, "stop", "{parted:?}");
  assert_eq!((parted.expected.unregisters, parted.seen.unregisters), (1, 0), "{parted:?}");

  let parted = divergence(&close_before_register_skips_unregister.close_before_register_skips_unregister_test)
    .expect("closeBeforeRegisterSkipsUnregister parts");
  assert_eq!(parted.expected.action, "exitRegister", "{parted:?}");
  assert_eq!((parted.expected.unregisters, parted.seen.unregisters), (0, 1), "{parted:?}");
}

#[test]
fn system_drop_unregisters_actor_once() {
  let held = Arc::new(Held::default());
  let counts = Arc::new(Counts::default());
  let interceptor: Arc<dyn MessageDispatcherInterceptor> =
    Arc::new(Interceptor { counts: Arc::clone(&counts), register_gate: None });
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(TEST_DISPATCHER, Arc::new(HeldFactory(Arc::clone(&held))), Throughput::new(1))
    .with_interceptor(TEST_DISPATCHER, Arc::clone(&interceptor));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(dispatchers)
    .with_setup(short_close())
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = ActorSystem::with_setup("SystemDropMBT", Arc::new(ChannelBoundary::new()), setup);
  held.run_until_idle(&mut system);
  let (entered_tx, _entered_rx) = mpsc::channel();
  let (_release_tx, release_rx) = mpsc::channel();
  let release_rx = Arc::new(Mutex::new(release_rx));
  let (finished_tx, _finished_rx) = mpsc::channel();
  let actor_counts = Arc::clone(&counts);
  let actor = system.actor_of(
    Props::new(move || GatedCounter {
      counts: Arc::clone(&actor_counts),
      entered: entered_tx.clone(),
      release: Arc::clone(&release_rx),
      finished: finished_tx.clone(),
    })
    .with_dispatcher(TEST_DISPATCHER),
  );
  system.run_until_idle();
  actor.tell("message", system.dead_letters());
  drop(actor);
  drop(system);
  drop(held.drain_tasks());
  assert_eq!(count(&counts.registers), 1);
  assert_eq!(count(&counts.unregisters), 1);
  drop(interceptor);
}
