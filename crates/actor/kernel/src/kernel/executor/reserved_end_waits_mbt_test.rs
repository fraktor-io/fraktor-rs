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

//! 1:1 model-based tests replaying `specs/reserved_end_waits.qnt` against a
//! real [`Executor`] that two threads drive by hand (#2322).
//!
//! Each of the model's two threads is a real thread, so it is an execution
//! context of its own. It runs the real drives, and stops where a step of the
//! model ends: at the first moment when it holds no lock of the system and has
//! done the step ([`StopPoint`]). Another thread can look at the system only at
//! such a moment. So a drive that needs two sections for one step of the model
//! stops between them, and shows a state that the model does not have.
//!
//! - `queueTask`: the test thread sends the next of two actors its message.
//! - `takeTask(t)`: thread `t` calls `run_one` and stops once the list is
//!   shorter.
//! - `reserveEnd(t)`: the actor that thread `t` runs reserves the end with
//!   `reserve_termination`, as the stop of a guardian does.
//! - `leaveRun(t)`: the actor returns, and the thread stops once it has left
//!   its run frame.
//! - `settle(t)`: the thread goes on until `run_one` returns.
//! - `driveEmptyList(t)`: thread `t` calls `run_until_idle`, which finds no task
//!   and moves the end on. The thread watches whether it is in a run frame
//!   meanwhile.
//!
//! After each action every field but `mode` is read from the system. `listed`
//! is the length of the run list, and what the threads do is what each one saw
//! where it stopped. Once the end has started, the list holds the stops that the
//! end asks for, which the model leaves out. The driver then gives the empty
//! list that the start requires.
//!
//! The rows of the spec's runs (row 0 is the `init`):
//!
//! | run | checked at its own row | rejected at |
//! |---|---|---|
//! | `fixedIdleDriveLeavesTheEndToTheLastRunTest` | 0-10 | |
//! | `fixedLastSettleStartsTheEndTest` | 0-9 | |
//! | `takeBeforeFrameStartsTheEndEarlyTest` | 0-1 | 2 (`takeTask`) |
//! | `lookInFrameStrandsTheEndTest` | 0-4 | 5 (`lookInFrame`) |

use alloc::{format, rc::Rc, vec::Vec};
use core::cell::{Cell, RefCell};

use quint_connect::{runner::run_test, Config, Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::reserved_end_waits_test::{end_has_started, hand_driven_executor, StopPoint};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants, named_mbt_config, pick_i64, rejected_as_named, run_mbt, TraceMutant,
};

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::thread_local;

const SPEC: &str = "../../crates/actor/bundle/specs/reserved_end_waits.qnt";
const SEED: &str = "0x2322";
const SAMPLES: usize = 300;
const STEPS: usize = 14;
const TASKS: usize = 2;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReservedEndState {
  queued: usize,
  listed: usize,
  ran: usize,
  active_runs: usize,
  doing1: i64,
  doing2: i64,
  reserved: bool,
  ending: bool,
  early: bool,
}

/// What a model thread does where it has stopped, numbered as in the model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Doing {
  Idle = 0,
  Holding = 1,
  Looking = 2,
  Running = 3,
  Settling = 4,
}

/// What the test thread asks a model thread to do next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Command {
  TakeTask,
  ReserveEnd,
  LeaveRun,
  Settle,
  DriveEmptyList,
}

/// A model thread's side of its talk with the test thread.
struct Talk {
  commands: Receiver<Command>,
  answers: Sender<Doing>,
}

thread_local! {
  static TALK: RefCell<Option<Talk>> = const { RefCell::new(None) };
  /// The command the thread goes on with, or `None` once the trace is over.
  static NEXT: Cell<Option<Command>> = const { Cell::new(None) };
}

/// Answers the command the thread has done, and waits for the next one.
fn stop_as(doing: Doing) {
  TALK.with_borrow(|talk| {
    let talk = talk.as_ref().expect("a model thread");
    talk.answers.send(doing).expect("the test thread keeps the answers");
    NEXT.set(talk.commands.recv().ok());
  });
}

/// Does what the test thread asks for while a drive runs it.
struct ModelActor {
  executor: Weak<Executor>,
  ran: Arc<AtomicUsize>,
}

impl Actor for ModelActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let executor = self.executor.upgrade().expect("the drive holds its system");
    while NEXT.get() == Some(Command::ReserveEnd) {
      executor.reserve_termination();
      stop_as(Doing::Running);
    }
    self.ran.fetch_add(1, Ordering::SeqCst);
    StopPoint::arm(move || !executor.has_own_active_run(), || stop_as(Doing::Settling));
    Ok(())
  }
}

/// Runs the next task of the list, and stops once it is off the list.
fn run_a_task(executor: &Arc<Executor>) {
  let waiting = executor.manual.waiting_tasks();
  let (list, frames) = (Arc::clone(executor), Arc::clone(executor));
  StopPoint::arm(
    move || list.manual.waiting_tasks() < waiting,
    move || stop_as(if frames.has_own_active_run() { Doing::Running } else { Doing::Holding }),
  );
  assert!(executor.run_one(), "the drive hands an actor its message");
  assert!(matches!(NEXT.take(), Some(Command::Settle) | None), "the drive ends with the settle");
}

/// Drives the system while its list is empty, and tells whether the thread was
/// in a run frame meanwhile. A frame counts until the end starts, which gives
/// the drive work of its own.
fn drive_an_empty_list(executor: &Arc<Executor>) -> Doing {
  let seen = Rc::new(Cell::new(Doing::Idle));
  let (watched, note) = (Arc::clone(executor), Rc::clone(&seen));
  StopPoint::arm(move || !end_has_started(&watched) && watched.has_own_active_run(), move || note.set(Doing::Looking));
  executor.run_until_idle();
  StopPoint::disarm();
  seen.get()
}

/// A thread of the model: a real thread that drives the system.
struct ModelThread {
  commands: Option<Sender<Command>>,
  answers: Receiver<Doing>,
  doing: Doing,
  handle: Option<JoinHandle<()>>,
}

impl ModelThread {
  fn spawn(executor: &Arc<Executor>) -> Self {
    let executor = Arc::clone(executor);
    let (commands, received) = channel();
    let (answered, answers) = channel();
    let handle = thread::spawn(move || {
      TALK.set(Some(Talk { commands: received, answers: answered }));
      stop_as(Doing::Idle);
      while let Some(command) = NEXT.take() {
        stop_as(match command {
          | Command::TakeTask => {
            run_a_task(&executor);
            Doing::Idle
          },
          | Command::DriveEmptyList => drive_an_empty_list(&executor),
          | command => panic!("{command:?} comes while a drive runs a task"),
        });
      }
    });
    let doing = answers.recv().expect("the model thread starts");
    Self { commands: Some(commands), answers, doing, handle: Some(handle) }
  }

  fn run(&mut self, command: Command) {
    self.commands.as_ref().expect("the trace goes on").send(command).expect("the model thread runs");
    self.doing = self.answers.recv().expect("the model thread answers");
  }
}

impl Drop for ModelThread {
  fn drop(&mut self) {
    drop(self.commands.take());
    if let Some(handle) = self.handle.take() {
      let _joined = handle.join();
    }
  }
}

struct ReservedEndDriver {
  threads: [ModelThread; 2],
  executor: Arc<Executor>,
  actors: Vec<ActorRef>,
  queued: usize,
  ran: Arc<AtomicUsize>,
  /// How many tasks had run when the end started.
  ran_before_the_end: Option<usize>,
}

impl Default for ReservedEndDriver {
  fn default() -> Self {
    let executor = hand_driven_executor("ReservedEndWaits");
    let ran = Arc::new(AtomicUsize::new(0));
    let actors = (0..TASKS)
      .map(|_| {
        let (system, ran) = (Arc::downgrade(&executor), Arc::clone(&ran));
        let actor = Props::new(move || ModelActor { executor: system.clone(), ran: Arc::clone(&ran) });
        executor.try_spawn_user(actor, None).expect("an actor for each task")
      })
      .collect();
    executor.run_until_idle();
    let threads = [ModelThread::spawn(&executor), ModelThread::spawn(&executor)];
    Self { threads, executor, actors, queued: 0, ran, ran_before_the_end: None }
  }
}

impl ReservedEndDriver {
  /// Lets the thread that `step` names do `command`.
  fn on_thread(&mut self, step: &Step, command: Command) -> MbtResult {
    match pick_i64(step, "t")? {
      | 1 => self.threads[0].run(command),
      | 2 => self.threads[1].run(command),
      | other => return Err(io::Error::other(format!("unexpected thread `{other}`")).into()),
    }
    Ok(())
  }

  fn ran(&self) -> usize {
    self.ran.load(Ordering::SeqCst)
  }
}

impl Driver for ReservedEndDriver {
  type State = ReservedEndState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> MbtResult {
    match step.action_taken.as_str() {
      | "Init" => *self = Self::default(),
      | "QueueTask" => {
        let actor = &self.actors[self.queued];
        actor.tell("message", actor.no_sender());
        self.queued += 1;
      },
      | "TakeTask" => self.on_thread(step, Command::TakeTask)?,
      | "ReserveEnd" => self.on_thread(step, Command::ReserveEnd)?,
      | "LeaveRun" => self.on_thread(step, Command::LeaveRun)?,
      | "Settle" => self.on_thread(step, Command::Settle)?,
      // The real drive has one way to look at an empty list.
      | "DriveEmptyList" | "LookInFrame" => self.on_thread(step, Command::DriveEmptyList)?,
      | "Stutter" => {},
      | other => return Err(io::Error::other(format!("the real drive has no step `{other}`")).into()),
    }
    if self.ran_before_the_end.is_none() && end_has_started(&self.executor) {
      self.ran_before_the_end = Some(self.ran());
    }
    Ok(())
  }
}

impl State<ReservedEndDriver> for ReservedEndState {
  fn from_driver(driver: &ReservedEndDriver) -> MbtResult<Self> {
    let (active_runs, reserved) = driver.executor.inner.with(|s| (s.active_runs, s.lifecycle.is_reserved()));
    let ending = driver.ran_before_the_end.is_some();
    Ok(Self {
      queued: driver.queued,
      listed: if ending { 0 } else { driver.executor.manual.waiting_tasks() },
      ran: driver.ran(),
      active_runs,
      doing1: driver.threads[0].doing as i64,
      doing2: driver.threads[1].doing as i64,
      reserved,
      ending,
      early: driver.ran_before_the_end.is_some_and(|ran| ran < driver.queued),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reserved_end_waits_matches_quint_spec() {
  for run in ["fixedIdleDriveLeavesTheEndToTheLastRunTest", "fixedLastSettleStartsTheEndTest"] {
    if let Err(error) = run_test(ReservedEndDriver::default(), named_mbt_config(SPEC, run, SEED)) {
      panic!("{run}: {error:#}");
    }
  }
  run_mbt(
    stringify!(reserved_end_waits_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    ReservedEndDriver::default(),
  );
}

type Mutant = TraceMutant<'static, ReservedEndState>;

/// The model that enters the frame in a later section has a task that is in no
/// list and no run, where the real drive is in its run frame.
fn holds_a_task_outside_a_frame(model: &ReservedEndState, rust: &ReservedEndState) -> bool {
  model.listed == rust.listed && model.active_runs + 1 == rust.active_runs
}

/// The model that looks at the empty list in a run frame counts a run that the
/// real drive does not have.
fn counts_a_look_as_a_run(model: &ReservedEndState, rust: &ReservedEndState) -> bool {
  model.listed == rust.listed && model.active_runs == rust.active_runs + 1
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reserved_end_waits_rejects_each_mutant() {
  assert_all_rejected([
    rejected_as_named(
      "takeBeforeFrameStartsTheEndEarlyTest",
      ReservedEndDriver::default(),
      Some("TakeTask"),
      holds_a_task_outside_a_frame,
      |driver| run_test(driver, named_mbt_config(SPEC, "takeBeforeFrameStartsTheEndEarlyTest", SEED)),
    ),
    rejected_as_named(
      "lookInFrameStrandsTheEndTest",
      ReservedEndDriver::default(),
      Some("LookInFrame"),
      counts_a_look_as_a_run,
      |driver| run_test(driver, named_mbt_config(SPEC, "lookInFrameStrandsTheEndTest", SEED)),
    ),
  ]);
  assert_rejects_mutants(
    stringify!(reserved_end_waits_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "take-before-frame",
        from: "s' = start(\"fixed\")",
        to: "s' = start(\"takeBeforeFrame\")",
        differs: holds_a_task_outside_a_frame,
      },
      Mutant {
        name: "look-in-frame",
        from: "s' = start(\"fixed\")",
        to: "s' = start(\"lookInFrame\")",
        differs: counts_a_look_as_a_run,
      },
    ],
    ReservedEndDriver::default,
  );
}
