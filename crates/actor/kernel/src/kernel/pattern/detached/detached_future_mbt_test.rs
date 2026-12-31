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

//! Replays `crates/actor/kernel/specs/impl/detached_future_impl.qnt` on a real
//! [`DetachedFuture`] and the dispatchers of a real system, via `quint-connect`
//! (#2587, stage 1b, #2684).
//!
//! Each walk begins on one of the six hosts of the model: a dispatcher that has threads,
//! or one that runs each task on the stack that brings it, with a detour that leads to
//! the threads of the internal dispatcher, to a system that has none, or nowhere.
//!
//! The threads keep their tasks until the walk lets one run, and the work stays in its
//! poll until the walk says how the poll ends. So a wake of the walk really comes while
//! another thread polls, and no state depends on how fast a thread is. Whatever may
//! begin a poll runs on a thread of its own. The walk goes on when that thread has begun
//! a poll, or has left.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::sync::{Arc, Weak};
use alloc::vec::Vec;
use core::cell::Cell;
use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::result;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Mutex};
use std::thread::{self, JoinHandle};
use std::thread_local;

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
  WakeSignalFactory,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::DetachedFuture;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, INTERNAL_DISPATCHER_ID};
use crate::kernel::message::Message;
use crate::kernel::sync::{into_waker, ArcWake};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants, assert_rejects_mutants_at, dilated, finishes_within, named_mbt_config,
  pick_bool, pick_value, rejected_as_named, run_mbt, ChannelBoundary, CondvarSignal, TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/detached_future_impl.qnt";
const SEED: &str = "0x2587";
const SAMPLES: usize = 200;
const STEPS: usize = 16;
/// The bounds for a mode that few walks can tell from the real future, and those early.
const RARE: (&str, usize, usize) = (SEED, 2_000, 8);
const DISPATCHER: &str = "plugin-dispatcher";
/// How long a thread gets to begin a poll or to leave. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);
/// How long a replay gets. A walk that polls the work by itself would never return.
const DEADLINE: Duration = Duration::from_secs(300);

struct Signals;

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// The tasks of an executor. Its threads keep them for the walk, and without threads each
/// runs on the stack that brings it.
struct Dispatched {
  has_threads: bool,
  waiting: Mutex<VecDeque<Runnable>>,
  refuses: AtomicBool,
  /// How many failures were reported to it.
  reports: AtomicUsize,
}

type Tasks = Arc<Dispatched>;

impl Dispatched {
  fn new(has_threads: bool) -> Tasks {
    let (waiting, refuses, reports) = (Mutex::default(), AtomicBool::new(false), AtomicUsize::new(0));
    Arc::new(Self { has_threads, waiting, refuses, reports })
  }

  fn take(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    if self.refuses.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(task).into());
    }
    if self.has_threads {
      self.waiting.lock().unwrap().push_back(task);
    } else {
      task.run();
    }
    Ok(())
  }

  fn count(&self) -> usize {
    self.waiting.lock().unwrap().len()
  }

  fn first(&self) -> Option<Runnable> {
    self.waiting.lock().unwrap().pop_front()
  }

  /// Puts `tasks` in the place of those that wait, and returns these.
  fn swap(&self, tasks: VecDeque<Runnable>) -> VecDeque<Runnable> {
    mem::replace(&mut *self.waiting.lock().unwrap(), tasks)
  }
}

/// Each executor that a dispatcher makes leaves its tasks at the same place.
struct Pooled(Tasks);

impl DispatcherExecutor for Pooled {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    self.0.take(task)
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Pooled {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Self(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// An executor that belongs to no system, and so has no detour.
struct Loose(Tasks);

impl Loose {
  fn shared(tasks: &Tasks) -> Arc<dyn TaskExecutor> {
    Arc::from(Box::new(Self(Arc::clone(tasks))) as Box<dyn TaskExecutor>)
  }
}

impl TaskExecutor for Loose {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> result::Result<(), ExecutionFailure> {
    assert!(self.0.take(Runnable::from_boxed(task)).is_ok(), "the executor refuses the task");
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {
    self.0.reports.fetch_add(1, Ordering::AcqRel);
  }
}

/// Hands the dispatcher it runs on to the walk.
struct Plugin(mpsc::Sender<Arc<dyn TaskExecutor>>);

impl Actor for Plugin {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    drop(self.0.send(context.dispatcher()));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

/// Drives the system, and runs the tasks of its dispatchers, until none is left.
fn run_system(system: &mut ActorSystem, dispatchers: &[Tasks]) {
  system.run_until_idle();
  while let Some(task) = dispatchers.iter().find_map(|tasks| tasks.first()) {
    task.run();
    system.run_until_idle();
  }
}

/// Takes the dispatcher from an actor that runs on it, as a plugin does. The actor has
/// stopped when the walk begins, so the dispatcher only gets the tasks of the work.
fn dispatcher_of_an_actor(system: &mut ActorSystem, dispatchers: &[Tasks]) -> Result<Arc<dyn TaskExecutor>> {
  let (send, received) = mpsc::channel();
  let plugin = system.actor_of(Props::new(move || Plugin(send.clone())).with_dispatcher(DISPATCHER));
  run_system(system, dispatchers);
  let dispatcher = received.try_recv()?;
  system.stop(&plugin);
  run_system(system, dispatchers);
  Ok(dispatcher)
}

thread_local! {
  /// Whether the store acts on this thread, and may hold its lock.
  static IN_STORE: Cell<bool> = const { Cell::new(false) };
}

/// How the walk ends a poll.
enum End {
  Pends,
  Returns,
  Panics,
}

/// What a thread of the walk tells it.
enum Event {
  /// A poll has begun, and stays until the walk ends it.
  Begun,
  /// The thread has left.
  Left,
}

/// Tells the walk that a thread leaves, also when it unwinds.
struct Leaves(mpsc::Sender<Event>);

impl Drop for Leaves {
  fn drop(&mut self) {
    drop(self.0.send(Event::Left));
  }
}

#[derive(Default)]
struct Seen {
  polling: usize,
  polls: usize,
  released: bool,
  on_store_stack: bool,
  waker: Option<Waker>,
}

/// The work, which stays in each poll until the walk ends it.
struct Work {
  seen: Arc<Mutex<Seen>>,
  events: mpsc::Sender<Event>,
  ends: mpsc::Receiver<End>,
  result: Weak<()>,
}

impl Future for Work {
  /// Counted by the walk, which has the only other one.
  type Output = Option<Arc<()>>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = {
      let mut seen = self.seen.lock().unwrap();
      seen.polling += 1;
      seen.polls += 1;
      seen.on_store_stack = IN_STORE.get();
      seen.waker.replace(context.waker().clone())
    };
    drop(previous);
    drop(self.events.send(Event::Begun));
    // A walk that is over ends the work, too.
    let end = self.ends.recv().unwrap_or(End::Returns);
    self.seen.lock().unwrap().polling -= 1;
    match end {
      | End::Pends => Poll::Pending,
      | End::Returns => Poll::Ready(self.result.upgrade()),
      | End::Panics => panic!("the walk ends the work with a panic"),
    }
  }
}

impl Drop for Work {
  fn drop(&mut self) {
    let mut seen = self.seen.lock().unwrap();
    seen.released = true;
    seen.on_store_stack = IN_STORE.get();
  }
}

type Detached = DetachedFuture<Option<Arc<()>>>;

/// Counts how often the one that waits is woken. A waker that is kept holds it.
#[derive(Default)]
struct Woken(AtomicUsize);

impl ArcWake for Woken {
  fn wake_by_ref(&self) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

/// What the one that waits has done.
enum Did {
  /// Nothing. The call that starts the work has not returned.
  Nothing,
  Got(Detached),
  Asked(Detached),
  HadAnswer(Detached),
  LeftCallback,
  /// The callback came after the answer, and panicked.
  Misused,
  Gone,
}

struct Waiter {
  did: Did,
  woken: Arc<Woken>,
  /// The executor of the callback.
  executor: Tasks,
  /// How often the callback was called. It holds this as long as it exists.
  calls: Arc<AtomicUsize>,
}

impl Waiter {
  fn new() -> Self {
    Self { did: Did::Nothing, woken: Arc::default(), executor: Dispatched::new(true), calls: Arc::default() }
  }

  /// Takes the future, which the step puts back or gives away.
  fn future(&mut self) -> Result<Detached> {
    match mem::replace(&mut self.did, Did::Nothing) {
      | Did::Got(future) | Did::Asked(future) | Did::HadAnswer(future) => Ok(future),
      | _ => Err(io::Error::other("the one that waits has no future").into()),
    }
  }

  fn asks(&mut self) -> Result {
    let mut future = self.future()?;
    let waker = into_waker(Arc::clone(&self.woken));
    let answer = Pin::new(&mut future).poll(&mut Context::from_waker(&waker));
    self.did = if answer.is_ready() { Did::HadAnswer(future) } else { Did::Asked(future) };
    Ok(())
  }

  fn leaves_callback(&mut self, refused: bool) -> Result {
    let future = self.future()?;
    self.executor.refuses.store(refused, Ordering::Release);
    let (calls, executor) = (Arc::clone(&self.calls), Loose::shared(&self.executor));
    let callback = move |_outcome| {
      calls.fetch_add(1, Ordering::AcqRel);
    };
    let left = catch_unwind(AssertUnwindSafe(|| future.on_complete(callback, executor)));
    self.did = if left.is_ok() { Did::LeftCallback } else { Did::Misused };
    Ok(())
  }

  fn callback_runs(&self) -> Result {
    self.executor.first().ok_or_else(|| io::Error::other("no callback waits for its executor"))?.run();
    Ok(())
  }

  fn goes(&mut self) -> Result {
    drop(self.future()?);
    self.did = Did::Gone;
    Ok(())
  }

  /// Where it stands, by the names of the model.
  fn stands(&self) -> &'static str {
    match self.did {
      | Did::Nothing => "starts",
      | Did::Got(_) => "has",
      | Did::Asked(_) => "waits",
      | Did::HadAnswer(_) => "answered",
      | Did::LeftCallback => self.callback_stands(),
      | Did::Misused => "misused",
      | Did::Gone => "gone",
    }
  }

  fn callback_stands(&self) -> &'static str {
    let exists = Arc::strong_count(&self.calls) > 1;
    let (calls, reports) = (self.calls.load(Ordering::Acquire), self.executor.reports.load(Ordering::Acquire));
    match (exists, self.executor.count(), calls, reports) {
      | (true, 0, 0, 0) => "calls",
      | (true, 1, 0, 0) => "handedOver",
      | (false, 0, 1, 0) => "called",
      | (false, 0, 0, 1) => "refused",
      | (false, 0, 0, 0) => "unheard",
      | _ => "nowhere that the model knows",
    }
  }
}

/// One walk: the work, its host, and the one that waits for it.
struct Walk {
  /// Goes first with the walk. A poll that the end of the system still runs then ends at
  /// once, see [`Walk::drop`].
  ends: mpsc::Sender<End>,
  system: Option<ActorSystem>,
  /// The dispatcher of the work.
  dispatcher: Tasks,
  /// The threads of the detour, if it leads to any.
  threads: Option<Tasks>,
  /// Whether nothing but the dispatcher has threads. Once its system has gone, the work
  /// asks it with an empty task whether they go on.
  asks_threads: bool,
  seen: Arc<Mutex<Seen>>,
  events: (mpsc::Sender<Event>, mpsc::Receiver<Event>),
  /// The thread that the poll runs on. The first one returns the future.
  polling: Option<JoinHandle<Option<Detached>>>,
  waiter: Waiter,
  result: Arc<()>,
}

impl Walk {
  fn start(own_threads: bool, detour: &str) -> Result<Self> {
    let (dispatcher, internal) = (Dispatched::new(own_threads), Dispatched::new(true));
    let threads = (detour == "threads").then_some(internal);
    let mut dispatchers = Dispatchers::with_defaults();
    for (id, tasks) in [(DISPATCHER, Some(&dispatcher)), (INTERNAL_DISPATCHER_ID, threads.as_ref())] {
      if let Some(tasks) = tasks {
        dispatchers = dispatchers.with_executor(id, Arc::new(Pooled(Arc::clone(tasks))), Throughput::new(5));
      }
    }
    // The walk keeps the tasks of the internal dispatcher, so a logger that is an
    // actor would never say that it is ready.
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(Signals)))
      .with_setup(LoggersSetup::defaults().with_loggers(Vec::from([LoggerSpec::standard_out_logger()])))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("DetachedFutureReplay", Arc::new(ChannelBoundary::new()), setup);
    let tasks: Vec<Tasks> = threads.iter().chain([&dispatcher]).cloned().collect();
    let context = dispatcher_of_an_actor(&mut system, &tasks)?;
    let context = if detour == "none" { Loose::shared(&dispatcher) } else { context };
    let events = mpsc::channel();
    let (end, ends) = mpsc::channel();
    let (seen, result) = (Arc::<Mutex<Seen>>::default(), Arc::new(()));
    let work = Work { seen: Arc::clone(&seen), events: events.0.clone(), ends, result: Arc::downgrade(&result) };
    let mut walk = Self {
      ends: end,
      system: Some(system),
      dispatcher,
      threads,
      asks_threads: own_threads && detour == "system",
      seen,
      events,
      polling: None,
      waiter: Waiter::new(),
      result,
    };
    walk.act(move || Some(DetachedFuture::start(work, context)))?;
    Ok(walk)
  }

  /// Runs `act` on a thread of its own, until a poll has begun there or it is over.
  fn act(&mut self, act: impl FnOnce() -> Option<Detached> + Send + 'static) -> Result {
    let leaves = Leaves(self.events.0.clone());
    let acting = thread::spawn(move || {
      let _leaves = leaves;
      act()
    });
    self.settle(acting)
  }

  /// Ends the poll. The next one may begin on the same thread.
  fn end(&mut self, end: End) -> Result {
    let polling = self.polling.take().ok_or_else(|| io::Error::other("no poll runs"))?;
    self.ends.send(end)?;
    self.settle(polling)
  }

  fn settle(&mut self, acting: JoinHandle<Option<Detached>>) -> Result {
    match self.events.1.recv_timeout(dilated(HUNG))? {
      | Event::Begun => self.polling = Some(acting),
      | Event::Left => {
        let started = acting.join().map_err(|_| io::Error::other("a panic reached the one that acts"))?;
        if let Some(future) = started {
          self.waiter.did = Did::Got(future);
          self.answer_the_work();
        }
      },
    }
    Ok(())
  }

  /// Takes the question of [`asks_threads`](Self::asks_threads), which came last.
  fn answer_the_work(&self) {
    if self.asks_threads && self.system.is_none() {
      let question = self.dispatcher.waiting.lock().unwrap().pop_back();
      drop(question);
    }
  }

  fn store_acts(&mut self, waker: Option<Waker>, act: fn(Waker)) -> Result {
    let waker = waker.ok_or_else(|| io::Error::other("the store has no waker"))?;
    self.act(move || {
      IN_STORE.set(true);
      act(waker);
      None
    })
  }

  fn wake(&mut self) -> Result {
    let waker = self.seen.lock().unwrap().waker.clone();
    self.store_acts(waker, Waker::wake)
  }

  fn store_forgets(&mut self) -> Result {
    let waker = self.seen.lock().unwrap().waker.take();
    self.store_acts(waker, drop)
  }

  /// Lets the dispatcher refuse the poll that `act` asks for.
  fn refused(&mut self, act: impl FnOnce(&mut Self) -> Result) -> Result {
    self.dispatcher.refuses.store(true, Ordering::Release);
    let acted = act(self);
    self.dispatcher.refuses.store(false, Ordering::Release);
    acted
  }

  /// The threads that the polls of the work wait at. Without any they wait at the system.
  fn threads_of_polls(&self) -> Option<Tasks> {
    if self.dispatcher.has_threads {
      Some(Arc::clone(&self.dispatcher))
    } else {
      self.threads.clone()
    }
  }

  /// Runs the first task of `threads`, or else those of the system, which is driven.
  fn run_task_of(&mut self, threads: Option<Tasks>) -> Result {
    if let Some(threads) = threads {
      let task = threads.first().ok_or_else(|| io::Error::other("no task waits at the threads"))?;
      return self.act(move || {
        task.run();
        None
      });
    }
    let system = self.system.as_ref().ok_or_else(|| io::Error::other("the system is gone"))?.downgrade();
    self.act(move || {
      system.run_until_idle();
      None
    })
  }

  fn turn_lost(&self) -> Result {
    let turn = self.threads_of_polls().and_then(|threads| threads.first());
    drop(turn.ok_or_else(|| io::Error::other("no poll waits at the threads"))?);
    Ok(())
  }

  /// Ends the system and drops it. The threads keep the tasks of the work. What comes
  /// meanwhile is for the system, or the question of
  /// [`asks_threads`](Self::asks_threads).
  fn system_goes(&mut self) -> Result {
    let mut system = self.system.take().ok_or_else(|| io::Error::other("the system is gone"))?;
    let dispatchers: Vec<Tasks> = self.threads.iter().chain([&self.dispatcher]).cloned().collect();
    let kept: Vec<_> = dispatchers.iter().map(|tasks| tasks.swap(VecDeque::new())).collect();
    let end = system.terminate();
    run_system(&mut system, &dispatchers);
    drop(system);
    for (tasks, kept) in dispatchers.iter().zip(kept) {
      drop(tasks.swap(kept));
    }
    if end.is_completed() {
      Ok(())
    } else {
      Err(io::Error::other("the system has not ended").into())
    }
  }

  fn follow(&mut self, action: &str) -> Result {
    match action {
      | "Wake" => self.wake(),
      | "WakeRefused" => self.refused(Self::wake),
      | "StoreForgets" => self.store_forgets(),
      | "PollBegins" => self.run_task_of(self.threads_of_polls()),
      | "PollPends" => self.end(End::Pends),
      | "PollReturns" => self.end(End::Returns),
      | "PollPanics" => self.end(End::Panics),
      | "PollPendsRefused" => self.refused(|walk| walk.end(End::Pends)),
      | "TurnLost" => self.turn_lost(),
      | "EndRuns" => self.run_task_of(self.threads.clone()),
      | "SystemGoes" => self.system_goes(),
      | "WaiterAsks" => self.waiter.asks(),
      | "WaiterCalls" => self.waiter.leaves_callback(false),
      | "WaiterCallsInVain" => self.waiter.leaves_callback(true),
      | "CallbackRuns" => self.waiter.callback_runs(),
      | "WaiterGoes" => self.waiter.goes(),
      | "Rests" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  /// The tasks of the work that wait at threads or at the system.
  fn waiting(&self) -> usize {
    let at_threads = self.dispatcher.count() + self.threads.as_ref().map_or(0, |threads| threads.count());
    let tables = self.system.as_ref().and_then(|system| system.downgrade().boundary_gate()?.system_tables());
    at_threads + usize::from(tables.is_some_and(|tables| tables.has_internal_tasks()))
  }
}

impl Drop for Walk {
  /// Ends the system before it goes. Its guardians stop on the threads that the walk
  /// holds, and the drop of the system waits for them.
  fn drop(&mut self) {
    // A poll that still runs ends at once when nobody can end it any more.
    drop(mem::replace(&mut self.ends, mpsc::channel().0));
    if let Some(mut system) = self.system.take() {
      let dispatchers: Vec<Tasks> = self.threads.iter().chain([&self.dispatcher]).cloned().collect();
      drop(system.terminate());
      run_system(&mut system, &dispatchers);
    }
  }
}

/// What of the model's state shows outside.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Modelled {
  polling: usize,
  queued: usize,
  polls: usize,
  end_queued: bool,
  released: bool,
  on_store_stack: bool,
  waiter: String,
  waiter_held: bool,
  waiter_wakes: usize,
  result_held: bool,
}

/// What the model and the real future are compared by. Nobody can tell a poll on its way
/// from the end of the work, so the tasks that wait are counted together.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Modelled")]
struct Observed {
  polling: usize,
  waiting: usize,
  polls: usize,
  released: bool,
  on_store_stack: bool,
  waiter: String,
  waiter_held: bool,
  waiter_wakes: usize,
  result_held: bool,
}

impl From<Modelled> for Observed {
  fn from(model: Modelled) -> Self {
    Self {
      polling: model.polling,
      waiting: model.queued + usize::from(model.end_queued),
      polls: model.polls,
      released: model.released,
      on_store_stack: model.on_store_stack,
      waiter: model.waiter,
      waiter_held: model.waiter_held,
      waiter_wakes: model.waiter_wakes,
      result_held: model.result_held,
    }
  }
}

impl Observed {
  /// The poll that runs, and the task that waits.
  fn turns(&self) -> usize {
    self.polling + self.waiting
  }
}

#[derive(Default)]
struct DetachedDriver(Option<Walk>);

impl State<DetachedDriver> for Observed {
  fn from_driver(driver: &DetachedDriver) -> Result<Self> {
    let walk = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk begins with its start"))?;
    let waiting = walk.waiting();
    let seen = walk.seen.lock().unwrap();
    Ok(Self {
      polling: seen.polling,
      waiting,
      polls: seen.polls,
      released: seen.released,
      on_store_stack: seen.on_store_stack,
      waiter: walk.waiter.stands().to_string(),
      waiter_held: Arc::strong_count(&walk.waiter.woken) > 1,
      waiter_wakes: walk.waiter.woken.0.load(Ordering::Acquire),
      result_held: Arc::strong_count(&walk.result) > 1,
    })
  }
}

impl ReplayDriver for DetachedDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = Some(Walk::start(pick_bool(step, "ownThreads")?, &pick_value::<String>(step, "detour")?)?);
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| io::Error::other("a walk begins with its start"))?.follow(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DetachedDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_detached_future_follows_the_model() {
  finishes_within(dilated(DEADLINE), "the replay of detached_future", || {
    for run in [
      "wakeDuringPollIsSeenTest",
      "workOutlivesItsWaiterTest",
      "waiterGoesWithTheResultTest",
      "workOutlivesItsSystemTest",
      "lostTurnIsAskedForAgainTest",
      "refusedPollFailsTheWorkTest",
      "refusedPollAfterTheFirstFailsTheWorkTest",
      "refusalFailsWorkThatNobodyWaitsForTest",
      "forgottenWorkGoesTest",
      "lostTurnOfForgottenWorkGoesTest",
      "pollTakesTheDetourTest",
      "systemWithoutThreadsTakesItsWorkAlongTest",
      "pollThatRunsAsItsSystemGoesIsTheLastTest",
      "resultOfTheLastPollArrivesTest",
      "firstPollGoesOnWithoutItsSystemTest",
      "endStaysWhereNobodyTakesItTest",
      "executorWithoutDetourPollsOnTheStackTest",
      "callbackIsATaskOfItsExecutorTest",
      "callbackAfterTheEndIsATaskAtOnceTest",
      "refusedCallbackIsNotCalledTest",
      "callbackOfForgottenWorkGoesUnheardTest",
      "callbackForWorkThatIsGoneGoesUnheardTest",
      "callbackAfterTheAnswerIsMisuseTest",
    ] {
      {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(
            env!("CARGO_MANIFEST_DIR"),
            &(named_mbt_config(SPEC, run, SEED)),
            DetachedDriver::default(),
          )
        } else {
          run_test(DetachedDriver::default(), named_mbt_config(SPEC, run, SEED))
        }
      }
      .unwrap_or_else(|err| panic!("{run}: {err:#}"));
    }
    run_mbt("detached_future", SPEC, None, SEED, SAMPLES, STEPS, DetachedDriver::default());
  });
}

/// How the model differs from the real future at the first step that tells them apart.
type Differs = fn(&Observed, &Observed) -> bool;

const LACKS_A_TURN: Differs = |model, real| (model.turns(), real.turns()) == (0, 1);
const HAS_A_SECOND_TURN: Differs = |model, real| (model.turns(), real.turns()) == (2, 1);
const LETS_THE_WORK_GO: Differs = |model, real| model.released && !real.released;
const KEEPS_THE_WORK: Differs = |model, real| !model.released && real.released;
const KEEPS_THE_WAITER: Differs = |model, real| real.released && model.waiter_held && !real.waiter_held;
const KEEPS_THE_RESULT: Differs = |model, real| real.released && model.result_held && !real.result_held;
const FORGETS_THE_REFUSAL: Differs =
  |model, real| !model.released && model.turns() == 0 && (real.released || real.waiting == 1);
const POLLS_ON_THE_STACK: Differs =
  |model, real| model.on_store_stack && (model.polling, real.polling, real.waiting) == (1, 0, 1);
const ENDS_ON_THE_STACK: Differs = |model, real| model.released && !real.released && real.waiting == 1;
const LOSES_THE_END: Differs = |model, real| !model.released && (model.waiting, real.waiting) == (0, 1);
const LOSES_THE_CALLBACK: Differs = |model, real| (model.waiter.as_str(), real.waiter.as_str()) == ("unheard", "calls");

const INIT: &str = "action init = initWith(\"correct\")";

const fn mutant(name: &'static str, to: &'static str, differs: Differs) -> TraceMutant<'static, Observed> {
  TraceMutant { name, from: INIT, to, differs }
}

/// Each broken mode of the model leaves the real future at the step that breaks its rule,
/// and there in the way the rule says: in the run that shows it, and in random walks.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_detached_future_leaves_each_broken_model_where_it_differs() {
  let runs = [
    ("losesWakeDuringPollTest", "PollPends", LACKS_A_TURN),
    ("pollsTwiceTest", "Wake", HAS_A_SECOND_TURN),
    ("endsWithWaiterTest", "WaiterGoes", LETS_THE_WORK_GO),
    ("endsWithSystemTest", "Wake", LACKS_A_TURN),
    ("forgetsRefusalTest", "WakeRefused", FORGETS_THE_REFUSAL),
    ("keepsWaiterTest", "EndRuns", KEEPS_THE_WAITER),
    ("keepsResultTest", "PollReturns", KEEPS_THE_RESULT),
    ("pollsOnTheStackTest", "Wake", POLLS_ON_THE_STACK),
    ("endsOnTheStackTest", "StoreForgets", ENDS_ON_THE_STACK),
    ("refusedWorkEndsOnTheStackTest", "WakeRefused", ENDS_ON_THE_STACK),
    ("losesTheEndTest", "WakeRefused", LOSES_THE_END),
    ("staysAfterSystemTest", "SystemGoes", KEEPS_THE_WORK),
    ("dropsCallbackTest", "WaiterCalls", LOSES_THE_CALLBACK),
  ];
  let one_step = [
    (mutant("losesWakeDuringPoll", "action init = initWith(\"losesWakeDuringPoll\")", LACKS_A_TURN), "PollPends"),
    (mutant("pollsTwice", "action init = initWith(\"pollsTwice\")", HAS_A_SECOND_TURN), "Wake"),
    (mutant("endsWithWaiter", "action init = initWith(\"endsWithWaiter\")", LETS_THE_WORK_GO), "WaiterGoes"),
    (mutant("pollsOnTheStack", "action init = onTheCaller(\"pollsOnTheStack\")", POLLS_ON_THE_STACK), "Wake"),
  ];
  // More than one step can tell these apart: a wake or the end of a poll asks for the next
  // one, and the work goes at several steps.
  let any_step = [
    mutant("endsWithSystem", "action init = initWith(\"endsWithSystem\")", LACKS_A_TURN),
    mutant("forgetsRefusal", "action init = initWith(\"forgetsRefusal\")", FORGETS_THE_REFUSAL),
    mutant("keepsResult", "action init = initWith(\"keepsResult\")", KEEPS_THE_RESULT),
    mutant("endsOnTheStack", "action init = initWith(\"endsOnTheStack\")", ENDS_ON_THE_STACK),
    mutant("losesTheEnd", "action init = initWith(\"losesTheEnd\")", LOSES_THE_END),
    mutant("staysAfterSystem", "action init = withoutThreads(\"staysAfterSystem\")", KEEPS_THE_WORK),
    mutant("dropsCallback", "action init = initWith(\"dropsCallback\")", LOSES_THE_CALLBACK),
  ];
  let rare = [mutant("keepsWaiter", "action init = initWith(\"keepsWaiter\")", KEEPS_THE_WAITER)];
  finishes_within(dilated(DEADLINE), "the broken modes of detached_future", move || {
    assert_all_rejected(runs.iter().map(|&(run, at, differs)| {
      rejected_as_named(run, DetachedDriver::default(), Some(at), differs, |driver| {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_mbt_config(SPEC, run, SEED)), driver)
        } else {
          run_test(driver, named_mbt_config(SPEC, run, SEED))
        }
      })
    }));
    let bounds = (SEED, SAMPLES, STEPS);
    assert_rejects_mutants_at("detached_future", SPEC, None, bounds, &one_step, DetachedDriver::default);
    assert_rejects_mutants("detached_future", SPEC, None, bounds, &any_step, DetachedDriver::default);
    assert_rejects_mutants("detached_future", SPEC, None, RARE, &rare, DetachedDriver::default);
  });
}
