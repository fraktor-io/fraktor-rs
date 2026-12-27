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

//! Replays `crates/actor/kernel/specs/impl/fatal_run_end_impl.qnt` against a real
//! [`Executor`] whose run a panic leaves (#2612, #2639, #2658).
//!
//! The panic unwinds on a thread of its own, which stops at the first moment
//! when it holds no lock of the system and a mailbox has come back or the end has
//! been requested ([`StopPoint`]). So the replay sees the order of the unwind, and
//! another thread can act between any two of its steps.
//!
//! - `startOnCallerDrive`, `startOnPoolTicket`: the decider of `/user` is about to
//!   panic in a caller's drive or in a ticket of the pool, and the failure of a
//!   second child waits in the mailbox of `/user`.
//! - `startOnSenderThread`: an actor of the calling-thread dispatcher is about to
//!   panic on the thread of an actor that sends to it.
//! - `releaseMailbox`, `requestEnd`: the thread goes on to its next stop.
//! - `returnError`: the thread goes on until its call has returned the panic, and
//!   the system runs what is left.
//! - The actions of the other thread are calls into the system.
//!
//! Every compared value is read from the system.

use alloc::{boxed::Box, format, string::ToString, vec, vec::Vec};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::fatal_end_test::{executor_with, CALLING_THREAD};
use super::pooled_ticket_test::HeldPool;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::executor::ActorCell;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc as KernelArc;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named_with_start, resolve_seed, StdLockFactory};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

use core::cell::{Cell, RefCell};
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::thread_local;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/fatal_run_end_impl.qnt";
const SEED: &str = "0x2639";
const SAMPLES: usize = 40;
const STEPS: usize = 10;
/// A mailbox that takes a lock when it looks at its queue. The own queue of a default
/// mailbox takes none (#2416), and the thread would pass the moment between the
/// release of the mailbox and the request for the end without a stop.
const LOCKING_MAILBOX: &str = "pekko.actor.mailbox.unbounded-control-aware-queue-based";
/// More pieces of work than any step of the model needs.
const WORK: usize = 64;

/// Where a thread stops once: at the first moment when it holds no lock of the
/// system and `due` holds. It runs `stop` there.
struct StopPoint {
  due: Box<dyn Fn() -> bool>,
  stop: Box<dyn FnOnce()>,
}

impl StopPoint {
  /// Arms the stop of the calling thread, in place of the one it had.
  fn arm(due: impl Fn() -> bool + 'static, stop: impl FnOnce() + 'static) {
    STOP.set(Some(Self { due: Box::new(due), stop: Box::new(stop) }));
  }

  /// Gives up the stop of the calling thread, if it has not come to it.
  fn disarm() {
    drop(STOP.take());
  }
}

thread_local! {
  static STOP: RefCell<Option<StopPoint>> = const { RefCell::new(None) };
  /// The locks this thread holds.
  static HELD: Cell<usize> = const { Cell::new(0) };
}

struct WatchedLocks;

impl LockFactory for WatchedLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(WatchedLock(StdLockFactory.new_lock()))
  }
}

struct WatchedLock(Box<dyn RawLock>);

impl WatchedLock {
  fn enter() {
    HELD.set(HELD.get() + 1);
  }

  fn leave() {
    HELD.set(HELD.get() - 1);
    // The point is out of its slot while `due` runs, which takes locks too.
    let Some(point) = (HELD.get() == 0).then(|| STOP.take()).flatten() else {
      return;
    };
    if (point.due)() {
      (point.stop)();
    } else {
      STOP.set(Some(point));
    }
  }
}

// SAFETY: the inner lock keeps the contract. `enter` and `leave` run outside
// its section and never touch it.
unsafe impl RawLock for WatchedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    Self::enter();
    self.0.lock(section);
    Self::leave();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    Self::enter();
    let ran = self.0.try_lock(section);
    Self::leave();
    ran
  }
}

/// A [`HeldPool`] that is a place to stop at as well, once it has taken a ticket.
/// The lists of the pools have locks of their own, which nobody watches.
#[derive(Clone)]
struct WatchedPool(HeldPool);

impl DispatcherExecutor for WatchedPool {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.execute(task)?;
    WatchedLock::enter();
    WatchedLock::leave();
    Ok(())
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

impl DispatcherExecutorFactory for WatchedPool {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunEndState {
  run_end: RunEnd,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunEnd {
  mailboxes_held: usize,
  end_requested: bool,
  second_child_decided: bool,
  post_stops: usize,
  callbacks_ran: usize,
  system_closed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Path {
  CallerDrive,
  PoolTicket,
  SenderThread,
}

impl Path {
  fn started_by(action: &str) -> Option<Self> {
    match action {
      | "startOnCallerDrive" => Some(Self::CallerDrive),
      | "startOnPoolTicket" => Some(Self::PoolTicket),
      | "startOnSenderThread" => Some(Self::SenderThread),
      | _ => None,
    }
  }
}

/// How far the thread that unwinds goes next.
enum Go {
  ToTheNextStop,
  ToTheEnd,
}

/// Where the thread that unwinds stops and waits for the test.
struct Gate {
  reached: Sender<()>,
  go_on: Receiver<Go>,
}

/// What a step of the unwind changes.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Progress {
  mailboxes_released: usize,
  end_requested: bool,
}

/// The system, and what its actors and callbacks have noted.
struct Shared {
  path: Path,
  executor: KernelArc<Executor>,
  pool: Option<HeldPool>,
  /// The mailboxes that the thread runs when the panic begins.
  run_mailboxes: OnceLock<Vec<KernelArc<Mailbox<ActorCell>>>>,
  /// How many of them have come back. The end of the system takes their cells.
  mailboxes_released: AtomicUsize,
  second_decided: AtomicBool,
  post_stops: AtomicUsize,
  callbacks: AtomicUsize,
  gate: Mutex<Option<Gate>>,
}

impl Shared {
  /// Runs the next piece of work, in the pool if the system has one.
  fn drive(&self) {
    match &self.pool {
      | Some(pool) => {
        pool.run_next();
      },
      | None => {
        Executor::lend(&self.executor, |executor| executor.run_one());
      },
    }
  }

  fn drive_until(&self, done: impl Fn() -> bool) {
    for _ in 0..WORK {
      if done() {
        return;
      }
      self.drive();
    }
  }

  /// A mailbox has come back once its cell is in it again. The one of `/user` is
  /// back once its next run, which takes the failure that waits, can start too.
  fn progress(&self) -> Progress {
    let mailboxes = self.run_mailboxes.get().map_or(&[][..], Vec::as_slice);
    let next_run_can_start = self.path == Path::SenderThread
      || self.pool.as_ref().map_or_else(|| self.executor.manual.has_any_runnable(), |pool| pool.held() > 0);
    if next_run_can_start {
      let released = mailboxes.iter().filter(|mailbox| mailbox.has_cell()).count();
      self.mailboxes_released.fetch_max(released, Ordering::SeqCst);
    }
    Progress {
      mailboxes_released: self.mailboxes_released.load(Ordering::SeqCst),
      end_requested: self.executor.settle_attention.is_end_raised(),
    }
  }

  /// Stops the calling thread until the test lets it go, and at each change of
  /// its progress after that.
  fn stop(self: &Arc<Self>, gate: Gate) {
    gate.reached.send(()).expect("the test waits for the stop");
    match gate.go_on.recv() {
      | Ok(Go::ToTheNextStop) => {
        let (before, now, next) = (self.progress(), Arc::clone(self), Arc::clone(self));
        StopPoint::arm(move || now.progress() != before, move || next.stop(gate));
      },
      | Ok(Go::ToTheEnd) | Err(_) => drop(gate),
    }
  }

  fn panic_here(self: &Arc<Self>) -> ! {
    let gate = self.gate.lock().unwrap().take().expect("the test has made the gate");
    self.stop(gate);
    panic!("a fatal error on purpose");
  }
}

struct Failing(&'static str);

impl Actor for Failing {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Err(ActorError::message(self.0))
  }
}

struct Panicking(Weak<Shared>);

impl Actor for Panicking {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.upgrade().expect("the test holds the system").panic_here()
  }
}

struct Forwarder(ActorRef);

impl Actor for Forwarder {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.tell(message, self.0.no_sender());
    Ok(())
  }
}

/// Counts its `post_stop`.
struct Witness(Weak<Shared>);

impl Actor for Witness {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if let Some(shared) = self.0.upgrade() {
      shared.post_stops.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

/// A system in whose run a fatal error unwinds.
struct Bench {
  path: Path,
  shared: Arc<Shared>,
  reached: Receiver<()>,
  go_on: Sender<Go>,
  unwinding: Option<JoinHandle<bool>>,
}

impl Bench {
  fn new(path: Path) -> Self {
    let pool = (path == Path::PoolTicket).then(HeldPool::default);
    let on_pool = pool.clone().map(|pool| Arc::new(WatchedPool(pool)) as Arc<dyn DispatcherExecutorFactory>);
    let ((reached, has_reached), (go_on, goes_on)) = (channel(), channel());
    let shared = Arc::new_cyclic(|decides: &Weak<Shared>| {
      let decides = decides.clone();
      let strategy = SupervisorStrategy::default_strategy().with_decider(move |_, cause| {
        let shared = decides.upgrade().expect("the test holds the system");
        if format!("{cause:?}").contains("first") {
          shared.panic_here();
        }
        shared.second_decided.store(true, Ordering::SeqCst);
        Directive::Restart
      });
      Shared {
        path,
        executor: executor_with("FatalRunEndMbt", on_pool, Arc::new(WatchedLocks), strategy),
        pool,
        run_mailboxes: OnceLock::new(),
        mailboxes_released: AtomicUsize::new(0),
        second_decided: AtomicBool::new(false),
        post_stops: AtomicUsize::new(0),
        callbacks: AtomicUsize::new(0),
        gate: Mutex::new(Some(Gate { reached, go_on: goes_on })),
      }
    });
    let mut bench = Self { path, shared, reached: has_reached, go_on, unwinding: None };
    bench.start();
    bench
  }

  fn spawn(&self, props: Props) -> ActorRef {
    self.shared.executor.try_spawn_user(props, None).expect("the actor starts")
  }

  fn start(&mut self) {
    let weak = Arc::downgrade(&self.shared);
    let witness = weak.clone();
    self.spawn(Props::new(move || Witness(witness.clone())));
    let callback = weak.clone();
    Executor::register_on_termination(&self.shared.executor, move || {
      if let Some(shared) = callback.upgrade() {
        shared.callbacks.fetch_add(1, Ordering::SeqCst);
      }
    })
    .expect("the callback is registered");
    let user = self.shared.executor.user_guardian().clone();
    let (first, second, run) = match self.path {
      | Path::SenderThread => {
        let panicking = self.spawn(Props::new(move || Panicking(weak.clone())).with_dispatcher(CALLING_THREAD));
        let target = panicking.clone();
        let sender = self.spawn(Props::new(move || Forwarder(target.clone())).with_mailbox(LOCKING_MAILBOX));
        (sender.clone(), None, vec![panicking, sender])
      },
      | Path::CallerDrive | Path::PoolTicket => {
        let first = self.spawn(Props::new(|| Failing("first")));
        (first, Some(self.spawn(Props::new(|| Failing("second")))), vec![user])
      },
    };
    self.shared.drive_until(|| false);
    let mailboxes = run.iter().map(|actor| self.shared.executor.mailbox_of(actor).expect("the actor has a mailbox"));
    assert!(self.shared.run_mailboxes.set(mailboxes.collect()).is_ok(), "the path starts once");

    first.tell("message", first.no_sender());
    let shared = Arc::clone(&self.shared);
    self.unwinding = Some(thread::spawn(move || {
      let unwound = panic::catch_unwind(AssertUnwindSafe(|| shared.drive_until(|| false))).is_err();
      StopPoint::disarm();
      // Without a panic nobody has taken the gate, and the test must not wait for it.
      drop(shared.gate.lock().unwrap().take());
      unwound
    }));
    self.reached.recv().expect("the thread comes to its fatal error");
    if let Some(second) = second {
      second.tell("message", second.no_sender());
      self.shared.drive();
      assert_eq!(self.shared.progress().mailboxes_released, 0, "the second failure waits for the run of `/user`");
    }
  }

  /// Lets the thread go on to its next stop, or to the end of its call.
  fn advance(&self) {
    self.go_on.send(Go::ToTheNextStop).expect("the thread waits at a stop");
    self.reached.recv().expect("the unwinding changes something");
  }

  fn finish(&mut self) -> bool {
    let Some(unwinding) = self.unwinding.take() else {
      return true;
    };
    let _ = self.go_on.send(Go::ToTheEnd);
    let unwound = unwinding.join().expect("the thread catches the panic");
    self.shared.drive_until(|| false);
    unwound
  }

  /// Runs `call` on another thread, and waits for it.
  fn elsewhere(&self, call: impl FnOnce(&Shared) + Send + 'static) {
    let shared = Arc::clone(&self.shared);
    thread::spawn(move || call(&shared)).join().expect("the call of the other thread returns");
  }

  fn state(&self) -> RunEndState {
    let progress = self.shared.progress();
    let run_end = RunEnd {
      mailboxes_held: if self.path == Path::SenderThread { 2 } else { 1 } - progress.mailboxes_released,
      end_requested: progress.end_requested,
      second_child_decided: self.shared.second_decided.load(Ordering::SeqCst),
      post_stops: self.shared.post_stops.load(Ordering::SeqCst),
      callbacks_ran: self.shared.callbacks.load(Ordering::SeqCst),
      system_closed: self.shared.executor.is_terminated(),
    };
    RunEndState { run_end }
  }
}

impl Drop for Bench {
  fn drop(&mut self) {
    self.finish();
  }
}

/// Replays the traces that start on `path`. The path is no part of the compared
/// state, so a trace of another path is an error.
struct RunEndDriver {
  path: Path,
  bench: Option<Bench>,
}

impl RunEndDriver {
  fn new(path: Path) -> Self {
    Self { path, bench: None }
  }
}

impl State<RunEndDriver> for RunEndState {
  fn from_driver(driver: &RunEndDriver) -> MbtResult<Self> {
    let bench = driver.bench.as_ref().ok_or_else(|| io::Error::other("the trace starts with a path"))?;
    Ok(bench.state())
  }
}

fn starts_trace(step: &dyn StepView) -> bool {
  step.action_taken() == "init" || Path::started_by(step.action_taken()).is_some()
}

impl ReplayDriver for RunEndDriver {
  type State = RunEndState;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    if starts_trace(step) {
      if Path::started_by(step.action_taken()).is_some_and(|path| path != self.path) {
        return Err(io::Error::other(format!("the driver replays {:?} only", self.path)).into());
      }
      self.bench = Some(Bench::new(self.path));
      return Ok(());
    }
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("the trace starts with a path"))?;
    match step.action_taken() {
      | "releaseMailbox" | "requestEnd" | "mutantRequestsBeforeRelease" | "mutantInnerRunEndsSystem" => {
        bench.advance();
      },
      | "returnError" | "mutantEndSkipsFailure" | "mutantErrorEndsNothing" => {
        assert!(bench.finish(), "the call that ran the actor returns the panic")
      },
      | "otherDecidesSecondChild" => {
        bench.elsewhere(|shared| shared.drive_until(|| shared.second_decided.load(Ordering::SeqCst)));
      },
      | "otherCallsSystem" | "mutantOtherCallCloses" => {
        bench.elsewhere(|shared| Executor::lend(&shared.executor, |_| ()));
      },
      | "otherRequestsEnd" => {
        bench.elsewhere(|shared| Executor::lend(&shared.executor, |executor| executor.begin_termination()));
      },
      | "otherEndsSystem" => bench.elsewhere(|shared| {
        Executor::lend(&shared.executor, |executor| executor.begin_termination());
        shared.drive_until(|| false);
      }),
      | "stayClosed" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RunEndDriver {
  type State = RunEndState;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// The walks from `path` that take the steps of the action `step`.
fn walks(path: Path, step: &str) -> Config<RunConfig> {
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: None,
    init: Some(format!("startOn{path:?}")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: resolve_seed(SEED),
  };
  Config { test_name: format!("fatal_run_end::{path:?}::{step}"), gen_config }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fatal_run_end_matches_quint_spec() {
  let failures: Vec<_> = [Path::CallerDrive, Path::PoolTicket, Path::SenderThread]
    .into_iter()
    .filter_map(|path| {
      {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(walks(path, "step")), RunEndDriver::new(path))
        } else {
          run_test(RunEndDriver::new(path), walks(path, "step"))
        }
      }
      .err()
      .map(|error| format!("{path:?}: {error:#}"))
    })
    .collect();
  assert!(failures.is_empty(), "the system leaves the model: {failures:#?}");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fatal_run_end_rejects_each_mutant() {
  type Differs = fn(&RunEndState, &RunEndState) -> bool;
  let requests_first: Differs = |model, system| {
    let (model, system) = (&model.run_end, &system.run_end);
    model.end_requested && !system.end_requested && system.mailboxes_held + 1 == model.mailboxes_held
  };
  let inner_run_ends: Differs = |model, system| {
    let open = RunEnd { end_requested: false, ..model.run_end.clone() };
    model.run_end.end_requested && model.run_end.mailboxes_held == 1 && system.run_end == open
  };
  let skips: Differs = |model, system| {
    let decided = RunEnd { second_child_decided: true, ..model.run_end.clone() };
    !model.run_end.second_child_decided && system.run_end == decided
  };
  let closes: Differs = |model, system| {
    model.run_end.system_closed && system.run_end == RunEnd { system_closed: false, ..model.run_end.clone() }
  };
  let ends_nothing: Differs = |model, system| {
    let (model, system) = (&model.run_end, &system.run_end);
    (model.system_closed, model.post_stops, model.callbacks_ran) == (false, 0, 0)
      && (system.system_closed, system.post_stops, system.callbacks_ran) == (true, 1, 1)
  };
  let mutants = [
    (Path::CallerDrive, "RequestsBeforeRelease", requests_first),
    (Path::PoolTicket, "RequestsBeforeRelease", requests_first),
    (Path::SenderThread, "InnerRunEndsSystem", inner_run_ends),
    (Path::CallerDrive, "EndSkipsFailure", skips),
    (Path::PoolTicket, "EndSkipsFailure", skips),
    (Path::CallerDrive, "OtherCallCloses", closes),
    (Path::SenderThread, "ErrorEndsNothing", ends_nothing),
  ];
  assert_all_rejected(mutants.map(|(path, mutant, differs)| {
    let (name, at) = (format!("{mutant} on {path:?}"), format!("mutant{mutant}"));
    rejected_as_named_with_start(&name, RunEndDriver::new(path), Some(&at), differs, starts_trace, Some(1), |driver| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walks(path, &format!("stepMutant{mutant}")), driver)
      } else {
        run_test(driver, walks(path, &format!("stepMutant{mutant}")))
      }
    })
  }));
}
