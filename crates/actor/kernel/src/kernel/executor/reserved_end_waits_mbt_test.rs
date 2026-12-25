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
//! real [`Executor`] whose actors two threads run by hand (#2322, #2532).
//!
//! Each of the model's two threads is a real thread, so it is an execution
//! context of its own. It runs the real drives, and stops where a step of the
//! model ends: at the first moment when it holds no lock of the system and has
//! done the step ([`StopPoint`]). Another thread can look at the system only at
//! such a moment. So a drive that needs two sections for one step of the model
//! stops between them, and shows a state that the model does not have there.
//!
//! - `queueTask`: the test thread sends the next of two actors its message.
//! - `takeTask(t)`: thread `t` calls `run_one` and stops once the list is
//!   shorter.
//! - `enterFrame(t)`: the thread goes on and stops once it is in a run frame.
//! - `sendAndRun(t)`: thread `t` sends to its own actor, which is on the
//!   calling-thread dispatcher, and stops once it is in a run frame.
//! - `keepRun(t)`: the own actor of thread `t` returns. Its run finds nothing
//!   more, and another message comes before the run gives the mailbox back. The
//!   thread stops once it has left the frame.
//! - `runOnward(t)`: the thread goes on and stops once it is in the next frame.
//! - `reserveEnd(t)`: the actor that thread `t` runs reserves the end with
//!   `reserve_termination`, as the stop of a guardian does.
//! - `leaveRun(t)`: the actor returns, and the thread stops once it has left
//!   its run frame.
//! - `settle(t)`: the thread goes on until `run_one` or the send returns.
//! - `driveEmptyList(t)`: thread `t` calls `run_until_idle`, which finds no task
//!   and moves the end on. The thread watches whether it is in a run frame
//!   meanwhile.
//! - `failDelivery(t)`: thread `t` sends to an actor whose mailbox fails outside
//!   the actor, and gets the failure back ([`fail_a_delivery`]).
//!
//! After each action every field but `mode` is read from the system. `listed`
//! is the length of the run list, `live` the count of live work, `handedOn`
//! whether an internal task waits, and what the threads do is what each one saw
//! where it stopped. The model ends where the end starts, and leaves out the work
//! that the end itself queues and runs. The driver then gives the values that the
//! start requires, and the threads go on with the end by themselves
//! ([`answer_once_the_end_starts`]). A thread that drives a fatal shutdown with the
//! next run in hand goes on until its own actor stops in that run, and stands
//! there. The drive is over then, so the driver reads the values from the system
//! again.
//!
//! The rows of the spec's runs (row 0 is the `init`):
//!
//! | run | checked at its own row | rejected at |
//! |---|---|---|
//! | `fixedIdleDriveLeavesTheEndToTheLastRunTest` | 0-12 | |
//! | `fixedLastSettleStartsTheEndTest` | 0-11 | |
//! | `fixedKeptRunHoldsTheEndBackTest` | 0-7 | |
//! | `fixedShutdownLeavesTheKeptRunToItsThreadTest` | 0-4 | |
//! | `fixedLastSettleDrivesTheShutdownTest` | 0-7 | |
//! | `decidesByListStartsTheEndEarlyTest` | 0-8 | 9 (`driveEmptyList`) |
//! | `decidesByListForgetsTheKeptRunTest` | 0-3 | 4 (`runOnward`) |
//! | `lookInFrameStrandsTheEndTest` | 0-5 | 6 (`lookInFrame`) |
//! | `waitsForTheCountHoldsTheKeptRunBackTest` | 0-3 | 4 (`runOnward`) |
//!
//! The spec has four more runs, with the steps of `stepWithSends`. A thread that
//! sends from outside every run takes a place in the count and then tries for the
//! bit of the mailbox. It takes no lock in between, so it cannot be stopped there.
//! `tools/kernel-loom-tests/tests/unlocked_send_loom.rs` runs these steps of the
//! real mailbox in every order, and `end_stage_work_test.rs` runs them on a real
//! system, where another piece of work stands for the place.

use alloc::{format, rc::Rc, vec::Vec};
use core::cell::{Cell, RefCell};

use quint_connect::{runner::run_test, Config, Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::reserved_end_waits_test::{
  after_the_last_look, end_has_started, fail_a_delivery, hand_driven_executor, in_a_run_frame, on_the_calling_thread,
  StopPoint,
};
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

const SPEC: &str = "../../crates/actor/kernel/specs/impl/reserved_end_waits_impl.qnt";
const SEED: &str = "0x2322";
const SAMPLES: usize = 300;
const STEPS: usize = 16;
const TASKS: usize = 2;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReservedEndState {
  queued: usize,
  listed: usize,
  ran: usize,
  live: usize,
  active_runs: usize,
  doing1: i64,
  doing2: i64,
  reserved: bool,
  handed_on: bool,
  fatal: bool,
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
  RunningOwn = 5,
  Keeping = 6,
  Waiting = 7,
}

/// What the test thread asks a model thread to do next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Command {
  TakeTask,
  EnterFrame,
  SendAndRun,
  KeepRun,
  RunOnward,
  ReserveEnd,
  LeaveRun,
  Settle,
  DriveEmptyList,
  FailDelivery,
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
  /// Whether the thread has answered its command before it has done it.
  static ANSWERED: Cell<bool> = const { Cell::new(false) };
}

/// Answers the command the thread has done.
fn answer(doing: Doing) {
  TALK.with_borrow(|talk| {
    let talk = talk.as_ref().expect("a model thread");
    talk.answers.send(doing).expect("the test thread keeps the answers");
  });
}

/// Waits for the next command.
fn await_command() {
  NEXT.set(TALK.with_borrow(|talk| talk.as_ref().expect("a model thread").commands.recv().ok()));
}

/// Answers the command the thread has done, and waits for the next one.
fn stop_as(doing: Doing) {
  answer(doing);
  await_command();
}

/// Lets the calling thread answer once the end has started, and go on with it.
/// The end stops every actor, and it waits for a thread that runs an actor of
/// the calling-thread dispatcher. That thread may stand at a step of the model.
fn answer_once_the_end_starts(executor: &Arc<Executor>, doing: Doing) {
  let ended = Arc::clone(executor);
  StopPoint::arm(
    move || end_has_started(&ended),
    move || {
      answer(doing);
      ANSWERED.set(true);
    },
  );
}

/// Does what the test thread asks for while a thread runs it, which is then
/// `running`. The thread that keeps the next run of the actor comes back to it.
struct ModelActor {
  executor: Weak<Executor>,
  running: Doing,
  kept: bool,
  ran: Arc<AtomicUsize>,
}

impl ModelActor {
  fn props(executor: &Arc<Executor>, running: Doing, ran: &Arc<AtomicUsize>) -> Props {
    let (executor, ran) = (Arc::downgrade(executor), Arc::clone(ran));
    Props::new(move || Self { executor: executor.clone(), running, kept: false, ran: Arc::clone(&ran) })
  }
}

impl Actor for ModelActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let executor = self.executor.upgrade().expect("the thread runs its system");
    while NEXT.get() == Some(Command::ReserveEnd) {
      executor.reserve_termination();
      stop_as(self.running);
    }
    self.ran.fetch_add(1, Ordering::SeqCst);
    let frames = Arc::clone(&executor);
    self.kept = NEXT.get() == Some(Command::KeepRun);
    if self.kept {
      let own = context.self_ref();
      after_the_last_look(move || own.tell("message", own.no_sender()));
      StopPoint::arm(
        move || !in_a_run_frame(&frames),
        move || {
          stop_as(Doing::Keeping);
          // A shutdown runs the stops of other actors in frames of its own first.
          if !shutdown_is_requested(&executor) {
            stop_in_the_frame(&executor, Doing::RunningOwn);
          }
        },
      );
    } else {
      StopPoint::arm(
        move || !in_a_run_frame(&frames),
        move || {
          stop_as(Doing::Settling);
          answer_once_the_end_starts(&executor, Doing::Idle);
        },
      );
    }
    Ok(())
  }

  /// A thread that has driven a shutdown with the next run in hand stops the
  /// actor in that run.
  fn post_stop(&mut self) -> Result<(), ActorError> {
    if self.kept && NEXT.get() == Some(Command::RunOnward) {
      stop_as(self.running);
    }
    Ok(())
  }
}

/// An actor that does nothing with its messages.
struct Ignores;

impl Actor for Ignores {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Returns whether a failed delivery asks for a shutdown that nobody drives yet.
fn shutdown_is_requested(executor: &Executor) -> bool {
  executor.inner.with(|s| s.lifecycle.is_fatal_shutdown_requested())
}

/// Lets the calling thread stop as `running` once it is in a run frame.
fn stop_in_the_frame(executor: &Arc<Executor>, running: Doing) {
  let frames = Arc::clone(executor);
  StopPoint::arm(move || in_a_run_frame(&frames), move || stop_as(running));
}

/// Runs the next task of the list, and stops once it is off the list and once
/// the thread is in the run frame.
fn run_a_task(executor: &Arc<Executor>) {
  let waiting = executor.manual.waiting_tasks();
  let (list, frames) = (Arc::clone(executor), Arc::clone(executor));
  StopPoint::arm(
    move || list.manual.waiting_tasks() < waiting,
    move || {
      stop_as(if in_a_run_frame(&frames) { Doing::Running } else { Doing::Holding });
      stop_in_the_frame(&frames, Doing::Running);
    },
  );
  assert!(executor.run_one(), "the drive hands an actor its message");
  assert!(matches!(NEXT.take(), Some(Command::Settle) | None), "the drive ends with the settle");
}

/// Sends a message to `own`, the calling thread's own actor. The send runs the
/// actor, and the thread stops once it is in the run frame.
fn send_and_run(executor: &Arc<Executor>, own: &ActorRef) {
  stop_in_the_frame(executor, Doing::RunningOwn);
  own.tell("message", own.no_sender());
  assert!(matches!(NEXT.take(), Some(Command::Settle) | None), "the send ends with the settle");
}

/// Drives the system while its list is empty, and tells whether the thread was
/// in a run frame meanwhile. A frame counts until the end starts, which gives
/// the drive work of its own.
fn drive_an_empty_list(executor: &Arc<Executor>) -> Doing {
  let seen = Rc::new(Cell::new(Doing::Idle));
  let (watched, drive, note) = (Arc::clone(executor), Arc::clone(executor), Rc::clone(&seen));
  StopPoint::arm(
    move || end_has_started(&watched) || in_a_run_frame(&watched),
    move || {
      if !end_has_started(&drive) {
        note.set(Doing::Looking);
      }
      answer_once_the_end_starts(&drive, note.get());
    },
  );
  executor.run_until_idle();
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
  /// Starts a thread that runs the actors of `executor`, `own` when it sends to
  /// it, and `failing` when a delivery is to fail.
  fn spawn(executor: &Arc<Executor>, own: ActorRef, failing: &ActorRef) -> Self {
    let (executor, failing) = (Arc::clone(executor), failing.clone());
    let (commands, received) = channel();
    let (answered, answers) = channel();
    let handle = thread::spawn(move || {
      TALK.set(Some(Talk { commands: received, answers: answered }));
      stop_as(Doing::Idle);
      while let Some(command) = NEXT.take() {
        let doing = match command {
          | Command::TakeTask => {
            run_a_task(&executor);
            Doing::Idle
          },
          | Command::SendAndRun => {
            send_and_run(&executor, &own);
            Doing::Idle
          },
          | Command::DriveEmptyList => drive_an_empty_list(&executor),
          | Command::FailDelivery => {
            fail_a_delivery(&executor, &failing);
            Doing::Idle
          },
          | command => panic!("{command:?} comes while the thread runs a task"),
        };
        StopPoint::disarm();
        if !ANSWERED.take() {
          answer(doing);
        }
        await_command();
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
  /// Whether a delivery has failed, so that the end is a fatal shutdown.
  failed: bool,
  /// How many tasks had run when the end started.
  ran_before_the_end: Option<usize>,
}

impl Default for ReservedEndDriver {
  fn default() -> Self {
    let executor = hand_driven_executor("ReservedEndWaits");
    let ran = Arc::new(AtomicUsize::new(0));
    let actor = |props| executor.try_spawn_user(props, None).expect("an actor for each task");
    let actors = (0..TASKS).map(|_| actor(ModelActor::props(&executor, Doing::Running, &ran))).collect();
    let owns = [(); 2].map(|()| actor(on_the_calling_thread(ModelActor::props(&executor, Doing::RunningOwn, &ran))));
    let failing = actor(on_the_calling_thread(Props::new(|| Ignores)));
    executor.run_until_idle();
    let threads = owns.map(|own| ModelThread::spawn(&executor, own, &failing));
    Self { threads, executor, actors, queued: 0, ran, failed: false, ran_before_the_end: None }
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

impl Drop for ReservedEndDriver {
  /// Lets both threads go on before one of them is joined, because it may wait
  /// for the other.
  fn drop(&mut self) {
    for thread in &mut self.threads {
      drop(thread.commands.take());
    }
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
      | "EnterFrame" => self.on_thread(step, Command::EnterFrame)?,
      | "SendAndRun" => {
        self.queued += 1;
        self.on_thread(step, Command::SendAndRun)?;
      },
      | "KeepRun" => {
        self.queued += 1;
        self.on_thread(step, Command::KeepRun)?;
      },
      | "RunOnward" => self.on_thread(step, Command::RunOnward)?,
      | "ReserveEnd" => self.on_thread(step, Command::ReserveEnd)?,
      | "LeaveRun" => self.on_thread(step, Command::LeaveRun)?,
      | "Settle" => self.on_thread(step, Command::Settle)?,
      // The threads go on with an end that has started by themselves.
      | "DriveEmptyList" | "LookInFrame" if self.ran_before_the_end.is_some() => {},
      // The real drive has one way to look at an empty list.
      | "DriveEmptyList" | "LookInFrame" => self.on_thread(step, Command::DriveEmptyList)?,
      | "FailDelivery" => {
        self.failed = true;
        self.on_thread(step, Command::FailDelivery)?;
      },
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
    let executor = &driver.executor;
    let ending = driver.ran_before_the_end.is_some();
    // The end queues and runs work of its own, which the model leaves out, until
    // it is left to the run of a thread.
    let stands_in_a_run = driver.threads.iter().any(|thread| thread.doing == Doing::RunningOwn);
    let (listed, live, active_runs, reserved) = if ending && !stands_in_a_run {
      (0, 0, 0, false)
    } else {
      let (active_runs, reserved) = executor.inner.with(|s| (s.active_runs, s.lifecycle.is_reserved()));
      (executor.manual.waiting_tasks(), executor.reservations.live(), active_runs, reserved)
    };
    Ok(Self {
      queued: driver.queued,
      listed,
      ran: driver.ran(),
      live,
      active_runs,
      doing1: driver.threads[0].doing as i64,
      doing2: driver.threads[1].doing as i64,
      reserved,
      handed_on: !ending && executor.has_internal_tasks(),
      fatal: !ending && shutdown_is_requested(executor),
      ending,
      early: !driver.failed && driver.ran_before_the_end.is_some_and(|ran| ran < driver.queued),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reserved_end_waits_matches_quint_spec() {
  for run in [
    "fixedIdleDriveLeavesTheEndToTheLastRunTest",
    "fixedLastSettleStartsTheEndTest",
    "fixedKeptRunHoldsTheEndBackTest",
    "fixedShutdownLeavesTheKeptRunToItsThreadTest",
    "fixedLastSettleDrivesTheShutdownTest",
  ] {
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

/// The model that decides by the list starts the end while a task counts, where
/// the real decision leaves the end reserved.
fn starts_the_end_over_a_live_task(model: &ReservedEndState, rust: &ReservedEndState) -> bool {
  model.ending && model.early && model.live > 0 && rust.reserved && !rust.ending
}

/// The model that looks at the empty list in a run frame counts a run that the
/// real drive does not have.
fn counts_a_look_as_a_run(model: &ReservedEndState, rust: &ReservedEndState) -> bool {
  model.listed == rust.listed && model.active_runs == rust.active_runs + 1
}

/// The model that drives a shutdown until nothing counts waits with the next run
/// in hand, where the real thread is in that run.
fn waits_with_the_next_run_in_hand(model: &ReservedEndState, rust: &ReservedEndState) -> bool {
  let (waiting, running) = (Doing::Waiting as i64, Doing::RunningOwn as i64);
  [(model.doing1, rust.doing1), (model.doing2, rust.doing2)].contains(&(waiting, running))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reserved_end_waits_rejects_each_mutant() {
  assert_all_rejected([
    rejected_as_named(
      "decidesByListStartsTheEndEarlyTest",
      ReservedEndDriver::default(),
      Some("DriveEmptyList"),
      starts_the_end_over_a_live_task,
      |driver| run_test(driver, named_mbt_config(SPEC, "decidesByListStartsTheEndEarlyTest", SEED)),
    ),
    rejected_as_named(
      "decidesByListForgetsTheKeptRunTest",
      ReservedEndDriver::default(),
      Some("RunOnward"),
      starts_the_end_over_a_live_task,
      |driver| run_test(driver, named_mbt_config(SPEC, "decidesByListForgetsTheKeptRunTest", SEED)),
    ),
    rejected_as_named(
      "lookInFrameStrandsTheEndTest",
      ReservedEndDriver::default(),
      Some("LookInFrame"),
      counts_a_look_as_a_run,
      |driver| run_test(driver, named_mbt_config(SPEC, "lookInFrameStrandsTheEndTest", SEED)),
    ),
    rejected_as_named(
      "waitsForTheCountHoldsTheKeptRunBackTest",
      ReservedEndDriver::default(),
      Some("RunOnward"),
      waits_with_the_next_run_in_hand,
      |driver| run_test(driver, named_mbt_config(SPEC, "waitsForTheCountHoldsTheKeptRunBackTest", SEED)),
    ),
  ]);
  assert_rejects_mutants(
    stringify!(reserved_end_waits_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "decides-by-list",
        from: "s' = start(\"fixed\")",
        to: "s' = start(\"decidesByList\")",
        differs: starts_the_end_over_a_live_task,
      },
      Mutant {
        name: "look-in-frame",
        from: "s' = start(\"fixed\")",
        to: "s' = start(\"lookInFrame\")",
        differs: counts_a_look_as_a_run,
      },
      Mutant {
        name: "waits-for-the-count",
        from: "s' = start(\"fixed\")",
        to: "s' = start(\"waitsForTheCount\")",
        differs: waits_with_the_next_run_in_hand,
      },
    ],
    ReservedEndDriver::default,
  );
}
