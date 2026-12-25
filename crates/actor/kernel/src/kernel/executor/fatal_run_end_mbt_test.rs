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
//! [`Executor`] whose run a panic leaves (#2612, #2639).
//!
//! The panic unwinds on a thread of its own, which stops at the first moment
//! when it holds no lock of the system and the turn of `/user`, the fatal mark
//! or the count of run frames has changed ([`StopPoint`]). So the replay sees the
//! order of the unwind, and another thread can act between any two of its steps.
//!
//! - `startOnCallerDrive`, `startOnPoolTicket`: the decider of `/user` is about to
//!   panic in a caller's drive or in a ticket of the pool, and the failure of a
//!   second child waits for the turn.
//! - `startOnSenderThread`: an actor of the calling-thread dispatcher is about to
//!   panic on the thread of an actor that sends to it.
//! - `releaseTurn`, `markFatal`, `leaveFrame`: the thread goes on to its next stop.
//! - `handleError`: the thread goes on until its call has returned the panic, and
//!   the pool runs what it holds.
//! - The actions of the other thread are calls into the system.
//!
//! Every compared value is read from the system.

use alloc::{format, string::ToString, vec::Vec};

use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::HeldPool;
use super::reserved_end_waits_test::{executor_without_catcher, StopPoint, CALLING_THREAD};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc as KernelArc;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named_with_start, resolve_seed};

use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, Weak};
use std::thread::{self, JoinHandle};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/fatal_run_end_impl.qnt";
const SEED: &str = "0x2639";
const SAMPLES: usize = 40;
const STEPS: usize = 10;
/// More pieces of work than any step of the model needs.
const WORK: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunEndState {
  turn_held: bool,
  fatal_marked: bool,
  frames: usize,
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
  turn_released: bool,
  fatal: bool,
  frames: usize,
}

/// The system, and what its actors and callbacks have noted.
struct Shared {
  executor: KernelArc<Executor>,
  pool: Option<HeldPool>,
  turn_released: AtomicBool,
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

  /// The failure of the second child can run as soon as `/user` has its turn
  /// back.
  fn progress(&self) -> Progress {
    if self.executor.manual.has_any_runnable() {
      self.turn_released.store(true, Ordering::SeqCst);
    }
    Progress {
      turn_released: self.turn_released.load(Ordering::SeqCst),
      fatal: self.executor.fatal.load(Ordering::SeqCst),
      frames: self.executor.inner.with(|s| s.active_runs),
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
    let ((reached, has_reached), (go_on, goes_on)) = (channel(), channel());
    let shared = Arc::new(Shared {
      executor: executor_without_catcher("FatalRunEndMbt", pool.as_ref()),
      pool,
      turn_released: AtomicBool::new(false),
      second_decided: AtomicBool::new(false),
      post_stops: AtomicUsize::new(0),
      callbacks: AtomicUsize::new(0),
      gate: Mutex::new(Some(Gate { reached, go_on: goes_on })),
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
    let decides = weak.clone();
    let strategy = SupervisorStrategy::default_strategy().with_decider(move |_, cause| {
      let shared = decides.upgrade().expect("the test holds the system");
      if format!("{cause:?}").contains("first") {
        shared.panic_here();
      }
      shared.second_decided.store(true, Ordering::SeqCst);
      Directive::Restart
    });
    self.shared.executor.set_guardian_strategy(strategy);
    let witness = weak.clone();
    self.spawn(Props::new(move || Witness(witness.clone())));
    let callback = weak.clone();
    Executor::register_on_termination(&self.shared.executor, move || {
      if let Some(shared) = callback.upgrade() {
        shared.callbacks.fetch_add(1, Ordering::SeqCst);
      }
    })
    .expect("the callback is registered");
    let (first, second) = match self.path {
      | Path::SenderThread => {
        let panicking = self.spawn(Props::new(move || Panicking(weak.clone())).with_dispatcher(CALLING_THREAD));
        (self.spawn(Props::new(move || Forwarder(panicking.clone()))), None)
      },
      | Path::CallerDrive | Path::PoolTicket => {
        let first = self.spawn(Props::new(|| Failing("first")));
        (first, Some(self.spawn(Props::new(|| Failing("second")))))
      },
    };
    self.shared.drive_until(|| false);

    first.tell("message", first.no_sender());
    let shared = Arc::clone(&self.shared);
    self.unwinding = Some(thread::spawn(move || {
      let unwound = panic::catch_unwind(AssertUnwindSafe(|| shared.drive_until(|| false))).is_err();
      StopPoint::disarm();
      unwound
    }));
    self.reached.recv().expect("the thread comes to its fatal error");
    if let Some(second) = second {
      second.tell("message", second.no_sender());
      self.shared.drive();
      assert!(!self.shared.progress().turn_released, "the second failure waits for the turn of `/user`");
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
    if self.shared.pool.is_some() {
      self.shared.drive_until(|| false);
    }
    unwound
  }

  /// Runs `call` on another thread, and waits for it.
  fn elsewhere(&self, call: impl FnOnce(&Shared) + Send + 'static) {
    let shared = Arc::clone(&self.shared);
    thread::spawn(move || call(&shared)).join().expect("the call of the other thread returns");
  }

  fn state(&self) -> RunEndState {
    let progress = self.shared.progress();
    RunEndState {
      turn_held: self.path != Path::SenderThread && !progress.turn_released,
      fatal_marked: progress.fatal,
      frames: progress.frames,
      second_child_decided: self.shared.second_decided.load(Ordering::SeqCst),
      post_stops: self.shared.post_stops.load(Ordering::SeqCst),
      callbacks_ran: self.shared.callbacks.load(Ordering::SeqCst),
      system_closed: self.shared.executor.is_terminated(),
    }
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

fn starts_trace(step: &Step) -> bool {
  step.action_taken == "init" || Path::started_by(&step.action_taken).is_some()
}

impl Driver for RunEndDriver {
  type State = RunEndState;

  fn step(&mut self, step: &Step) -> MbtResult {
    if starts_trace(step) {
      if Path::started_by(&step.action_taken).is_some_and(|path| path != self.path) {
        return Err(io::Error::other(format!("the driver replays {:?} only", self.path)).into());
      }
      self.bench = Some(Bench::new(self.path));
      return Ok(());
    }
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("the trace starts with a path"))?;
    match step.action_taken.as_str() {
      | "releaseTurn" | "markFatal" | "leaveFrame" | "mutantMarksBeforeTurn" | "mutantLeavesBeforeMark" => {
        bench.advance();
      },
      | "handleError" | "mutantHandlerSkipsFailure" => {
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
      run_test(RunEndDriver::new(path), walks(path, "step")).err().map(|error| format!("{path:?}: {error:#}"))
    })
    .collect();
  assert!(failures.is_empty(), "the system leaves the model: {failures:#?}");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fatal_run_end_rejects_each_mutant() {
  type Differs = fn(&RunEndState, &RunEndState) -> bool;
  let marks_first: Differs = |model, system| {
    (model.turn_held, model.fatal_marked) == (true, true) && (system.turn_held, system.fatal_marked) == (false, false)
  };
  let leaves_first: Differs = |model, system| {
    (model.fatal_marked, model.frames) == (false, 1) && (system.fatal_marked, system.frames) == (true, 2)
  };
  let closes: Differs =
    |model, system| model.system_closed && *system == RunEndState { system_closed: false, ..model.clone() };
  let skips: Differs = |model, system| {
    !model.second_child_decided && *system == RunEndState { second_child_decided: true, ..model.clone() }
  };
  let mutants = [
    (Path::CallerDrive, "HandlerSkipsFailure", skips),
    (Path::PoolTicket, "HandlerSkipsFailure", skips),
    (Path::CallerDrive, "MarksBeforeTurn", marks_first),
    (Path::PoolTicket, "MarksBeforeTurn", marks_first),
    (Path::SenderThread, "LeavesBeforeMark", leaves_first),
    (Path::CallerDrive, "OtherCallCloses", closes),
  ];
  assert_all_rejected(mutants.map(|(path, mutant, differs)| {
    let (name, at) = (format!("{mutant} on {path:?}"), format!("mutant{mutant}"));
    rejected_as_named_with_start(&name, RunEndDriver::new(path), Some(&at), differs, starts_trace, Some(1), |driver| {
      run_test(driver, walks(path, &format!("stepMutant{mutant}")))
    })
  }));
}
