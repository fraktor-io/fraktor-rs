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

//! Replays `crates/actor/kernel/specs/impl/receive_timeout_booking_impl.qnt` on a real
//! system whose actors run on threads and which nobody drives (#36).
//!
//! The two actors run on dispatchers of their own. Their executors hold every
//! task until the replay runs it on the thread of the actor, so a message that
//! arrives stays in the mailbox and can be counted. The scheduler moves on its
//! own thread, which sleeps until the replay lets it take a turn, and the clock
//! stands until the model advances it.
//!
//! Booking a look asks the boundary for the signal of a caller that waits, after
//! the task is on the queue of the scheduler and before the executor keeps the
//! task. The boundary belongs to the platform, so the replay holds the booking
//! thread there without a hook in the production code. The replay cannot hold a
//! thread between the executor's lock and the queue; `quint verify` covers those
//! orders.
//!
//! The states are compared where the model is settled: the messages sent to
//! each actor, and the threads held in a booking.

use std::boxed::Box;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc as StdArc, Condvar, Mutex};
use std::thread;
use std::time::Duration;
use std::vec::Vec;
use std::{format, io, mem, result, thread_local};

use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
  WakeSignalFactory,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Config, Driver, Result, State, Step};
use serde::de::IgnoredAny;
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_rejects_run_mutants, dilated, named_mbt_config, pick_i64, run_mbt_with_step, ChannelBoundary, RunMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/receive_timeout_booking_impl.qnt";
const SEED: &str = "0x24";
/// The scheduler ticks every 10 ms, and the model counts half ticks.
pub(super) const HALF_TICK: u64 = 5;
pub(super) const TICK: u64 = 2 * HALF_TICK;
pub(super) const SCHEDULER: usize = 2;
/// The thread of the actor whose run sends what is due for the others.
pub(super) const BYSTANDER: usize = 3;
const DISPATCHERS: [&str; 4] = ["first", "second", "", "bystander"];
/// A real time that no step of a working replay needs.
const GIVE_UP: Duration = Duration::from_secs(30);

pub(super) type Task = Runnable;

thread_local! {
  /// Which thread of the model this one is.
  static THREAD: Cell<Option<usize>> = const { Cell::new(None) };
}

#[derive(Default)]
pub(super) struct StageState {
  /// The replay is over: nothing is held any more.
  open: bool,
  /// The scheduler's thread has slept.
  scheduler_has_slept: bool,
  pub(super) asleep: bool,
  /// The scheduler's thread may take one turn.
  turn: bool,
  /// The threads that stop when they book a look.
  held_back: BTreeSet<usize>,
  /// The threads held in a booking.
  pub(super) booking: BTreeSet<usize>,
  running: BTreeSet<usize>,
  pub(super) now: u64,
  /// The dispatchers that refuse their tasks.
  pub(super) refusing: BTreeSet<usize>,
  /// The tasks each dispatcher was given.
  pub(super) tasks: BTreeMap<usize, Vec<Task>>,
  /// Whether a task that a thread gives to another one waits in `handed`.
  hands_over: bool,
  /// The tasks each dispatcher was given by a thread that is not its own,
  /// which wait for the replay to deliver them.
  handed: BTreeMap<usize, VecDeque<Task>>,
}

/// Decides which thread of the system runs.
#[derive(Default)]
pub(super) struct Stage {
  state: Mutex<StageState>,
  changed: Condvar,
}

impl Stage {
  pub(super) fn with<R>(&self, change: impl FnOnce(&mut StageState) -> R) -> R {
    let result = change(&mut self.state.lock().expect("lock the stage"));
    self.changed.notify_all();
    result
  }

  pub(super) fn wait_until(&self, what: &str, holds: impl Fn(&StageState) -> bool) {
    let state = self.state.lock().expect("lock the stage");
    let (state, waited) =
      self.changed.wait_timeout_while(state, dilated(GIVE_UP), |state| !holds(state)).expect("wait on the stage");
    drop(state);
    assert!(!waited.timed_out(), "waited too long until {what}");
  }

  /// Lets the scheduler's thread run until it sleeps again or books a look.
  fn scheduler_turn(&self) {
    self.with(|state| (state.turn, state.asleep) = (true, false));
    self.wait_until("the scheduler's thread sleeps", |state| state.asleep || state.booking.contains(&SCHEDULER));
  }

  /// Lets a free scheduler's thread take in what was scheduled.
  pub(super) fn take_in(&self) {
    if self.with(|state| !state.booking.contains(&SCHEDULER)) {
      self.scheduler_turn();
    }
  }

  /// Runs the tasks of `thread`'s dispatcher on that thread until none is left
  /// or, with `holds`, it books a look.
  pub(super) fn run(self: &StdArc<Self>, thread: usize, holds: bool) {
    let stage = StdArc::clone(self);
    self.run_on(thread, holds, move || loop {
      let tasks = stage.with(|state| mem::take(state.tasks.entry(thread).or_default()));
      if tasks.is_empty() {
        break;
      }
      tasks.into_iter().for_each(Runnable::run);
    });
  }

  /// Runs `body` as `thread` until it ends or, with `holds`, it books a look.
  pub(super) fn run_on(self: &StdArc<Self>, thread: usize, holds: bool, body: impl FnOnce() + Send + 'static) {
    self.with(|state| {
      state.running.insert(thread);
      if holds {
        state.held_back.insert(thread);
      }
    });
    let stage = StdArc::clone(self);
    thread::spawn(move || {
      THREAD.set(Some(thread));
      body();
      stage.with(|state| {
        state.held_back.remove(&thread);
        state.running.remove(&thread)
      });
    });
    self.wait_for(thread);
  }

  /// Lets a thread held in a booking go on.
  pub(super) fn release(&self, thread: usize) {
    self.with(|state| {
      state.asleep = false;
      state.booking.remove(&thread)
    });
    if thread == SCHEDULER {
      self.wait_until("the scheduler's thread sleeps or books again", |state| {
        state.asleep || state.booking.contains(&SCHEDULER)
      });
    } else {
      self.with(|state| state.asleep = !state.booking.contains(&SCHEDULER));
      self.wait_for(thread);
    }
    self.take_in();
  }

  /// Holds nothing any more, and waits for the threads that run. From then on
  /// a dispatcher runs a task on the thread that brings it, as the end of the
  /// system waits for its actors.
  pub(super) fn let_go(self: &StdArc<Self>) {
    self.with(|state| {
      state.open = true;
      state.booking.clear();
    });
    self.wait_until("the runs end", |state| state.running.is_empty());
    let (tasks, handed) = self.with(|state| (mem::take(&mut state.tasks), mem::take(&mut state.handed)));
    for (thread, tasks) in tasks {
      self.run_on(thread, false, move || tasks.into_iter().for_each(Runnable::run));
    }
    for (thread, tasks) in handed {
      self.run_on(thread, false, move || tasks.into_iter().for_each(Runnable::run));
    }
  }

  /// Holds the thread that books a look until the replay releases it.
  fn hold_booking(&self) {
    let Some(thread) = THREAD.get() else {
      return;
    };
    let held = self.with(|state| {
      let holds = !state.open && state.scheduler_has_slept && state.held_back.contains(&thread);
      if holds {
        state.booking.insert(thread);
      }
      holds
    });
    if held {
      self.wait_until("the replay releases the booking", |state| state.open || !state.booking.contains(&thread));
    }
  }

  fn wait_for(&self, thread: usize) {
    self.wait_until("the run ends", |state| !state.running.contains(&thread) || state.booking.contains(&thread));
  }
}

/// The signal of a thread that waits. Only the replay ends the sleep of the
/// scheduler's thread.
struct StageSignal(StdArc<Stage>);

impl WakeSignal for StageSignal {
  fn notify(&self) {}

  fn wait(&self, max: Duration) -> bool {
    let sleeps = THREAD.get() == Some(SCHEDULER)
      && self.0.with(|state| {
        state.scheduler_has_slept = true;
        state.asleep = !state.open;
        state.asleep
      });
    if !sleeps {
      thread::sleep(max.min(dilated(Duration::from_millis(1))));
      return true;
    }
    self.0.wait_until("the scheduler's thread may run", |state| state.open || state.turn);
    self.0.with(|state| state.turn = false);
    true
  }
}

struct StageSignals(StdArc<Stage>);

impl WakeSignalFactory for StageSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(StageSignal(StdArc::clone(&self.0)))
  }
}

/// Starts the scheduler's thread, which is held back in every booking.
struct SchedulerThread(StdArc<Stage>);

impl ThreadSpawner for SchedulerThread {
  fn spawn(&self, _name: &str, body: Box<dyn FnOnce() + Send>) -> result::Result<(), NoThread> {
    self.0.with(|state| state.held_back.insert(SCHEDULER));
    thread::spawn(move || {
      THREAD.set(Some(SCHEDULER));
      body();
    });
    Ok(())
  }
}

struct StageBoundary {
  mailbox: ChannelBoundary,
  stage: StdArc<Stage>,
}

impl ShardBoundary for StageBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::from_millis(self.stage.with(|state| state.now)))
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(SchedulerThread(StdArc::clone(&self.stage))))
  }

  fn post(&self, envelope: Envelope) {
    self.mailbox.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.mailbox.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.mailbox.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.mailbox.has_pending()
  }

  /// The scheduler asks for this signal in every scheduling call, once the task is
  /// on its queue.
  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.stage.hold_booking();
    None
  }

  fn close(&self) {
    self.mailbox.close();
  }
}

/// Gives the tasks of a dispatcher to the thread `thread`.
#[derive(Clone)]
struct StageExecutor {
  thread: usize,
  stage: StdArc<Stage>,
}

impl DispatcherExecutor for StageExecutor {
  fn execute(&self, task: Task) -> result::Result<(), ExecutionFailure> {
    let given = THREAD.get().is_some_and(|giver| giver != self.thread);
    if self.stage.with(|state| state.open) {
      task.run();
      return Ok(());
    }
    self.stage.with(|state| {
      if state.refusing.contains(&self.thread) {
        return Err(RejectedExecution::new(task).into());
      }
      if given && state.hands_over {
        state.handed.entry(self.thread).or_default().push_back(task);
      } else {
        state.tasks.entry(self.thread).or_default().push(task);
      }
      Ok(())
    })
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for StageExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

struct SetTimeout(ReceiveTimeoutSetting);
struct StopNow;
struct Nothing;

/// Counts its receive timeouts and turns the timeout off when one arrives.
struct Waiting {
  thread: usize,
  handled: Arc<AtomicU64>,
}

impl Actor for Waiting {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    assert_eq!(THREAD.get(), Some(self.thread), "an actor runs only on its dispatcher");
    if let Some(SetTimeout(setting)) = message.downcast_ref::<SetTimeout>() {
      context.set_receive_timeout(*setting);
    } else if message.is::<ReceiveTimeout>() {
      self.handled.fetch_add(1, Ordering::SeqCst);
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    } else if message.is::<StopNow>() {
      let own = context.self_ref();
      context.stop(&own);
    }
    Ok(())
  }
}

/// Starts a system whose `dispatchers` give their tasks to threads of `stage`,
/// plus an optional calling-thread dispatcher.
pub(super) fn staged_system(name: &str, stage: &StdArc<Stage>, dispatchers: &[(&str, usize)]) -> ActorSystem {
  let mut configured = Dispatchers::with_defaults();
  for &(id, thread) in dispatchers {
    let executor = StageExecutor { thread, stage: StdArc::clone(stage) };
    configured = configured.with_executor(id, Arc::new(executor), Throughput::new(5));
  }
  // The start of the system asks any other logger, and no thread has a turn yet.
  let loggers = LoggersSetup::defaults().with_loggers(Vec::from([LoggerSpec::standard_out_logger()]));
  let signals = DispatcherPrerequisites::new(Arc::new(StageSignals(StdArc::clone(stage))));
  let setup = ActorSystemSetup::empty().with_setup(signals).with_setup(configured).with_setup(loggers);
  let boundary = StageBoundary { mailbox: ChannelBoundary::new(), stage: StdArc::clone(stage) };
  ActorSystem::with_setup(name, Arc::new(boundary), setup)
}

/// Starts a staged system with a calling-thread dispatcher `calling_id` and a
/// self-driving scheduler controlled by `stage`.
pub(super) fn staged_calling_system(name: &str, stage: &StdArc<Stage>, calling_id: &str) -> ActorSystem {
  use alloc::string::String;

  use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind};

  let configured = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(calling_id), kind: DispatcherKind::CallingThread });
  let loggers = LoggersSetup::defaults().with_loggers(Vec::from([LoggerSpec::standard_out_logger()]));
  let signals = DispatcherPrerequisites::new(Arc::new(StageSignals(StdArc::clone(stage))));
  let setup = ActorSystemSetup::empty().with_setup(signals).with_setup(configured).with_setup(loggers);
  let boundary = StageBoundary { mailbox: ChannelBoundary::new(), stage: StdArc::clone(stage) };
  ActorSystem::with_setup(name, Arc::new(boundary), setup)
}

struct World {
  system: ActorSystem,
  stage: StdArc<Stage>,
  actors: [(ActorRef, Arc<AtomicU64>); 2],
  bystander: ActorRef,
}

impl World {
  fn new() -> Self {
    let stage = StdArc::new(Stage::default());
    stage.with(|state| state.hands_over = true);
    let dispatchers = [0, 1, BYSTANDER].map(|thread| (DISPATCHERS[thread], thread));
    let mut system = staged_system("ReceiveTimeoutBooking", &stage, &dispatchers);
    let mut start = |thread: usize| {
      let handled = Arc::new(AtomicU64::new(0));
      let count = Arc::clone(&handled);
      let props = Props::new(move || Waiting { thread, handled: Arc::clone(&count) });
      (system.actor_of(props.with_dispatcher(DISPATCHERS[thread])), handled)
    };
    let (actors, (bystander, _)) = ([start(0), start(1)], start(BYSTANDER));
    // A dispatcher that loses its last actor schedules its own shutdown, which
    // would look like a booking here. One more actor stays on each.
    for thread in [0, 1] {
      drop(start(thread));
    }
    system.run_until_idle();
    for thread in [0, 1, BYSTANDER] {
      stage.run(thread, false);
    }
    // Nobody drives the system from here on.
    stage.wait_until("the scheduler's thread sleeps", |state| state.asleep);
    Self { system, stage, actors, bystander }
  }

  /// Sends `message` to an actor and runs it.
  fn run(&self, actor: usize, message: Message, holds: bool) {
    self.actors[actor].0.tell(message, self.system.dead_letters());
    self.stage.run(actor, holds);
    self.stage.take_in();
  }

  fn step(&self, step: &dyn StepView) -> Result {
    let actor = || pick_i64(step, "actor").map(|actor| actor as usize);
    match step.action_taken() {
      | "SetTimeout" => {
        let delay = Duration::from_millis(pick_i64(step, "delay")? as u64 * TICK);
        self.run(actor()?, Message::new(SetTimeout(ReceiveTimeoutSetting::Finite(delay))), true);
      },
      | "TurnOff" => self.run(actor()?, Message::new(SetTimeout(ReceiveTimeoutSetting::Undefined)), false),
      | "StopActor" => self.run(actor()?, Message::new(StopNow), true),
      | "Deliver" => {
        let actor = actor()?;
        let given = self.stage.with(|state| {
          let task = state.handed.get_mut(&actor).and_then(VecDeque::pop_front);
          task.map(|task| state.tasks.entry(actor).or_default().push(task)).is_some()
        });
        if !given {
          return Err(io::Error::other(format!("no send waits on the dispatcher of actor {actor}")).into());
        }
        self.stage.run(actor, false);
        self.stage.take_in();
      },
      | "OtherRun" => {
        self.bystander.tell(Nothing, self.system.dead_letters());
        self.stage.run(BYSTANDER, false);
      },
      | "Keep" => self.stage.release(pick_i64(step, "thread")? as usize),
      | "Advance" => {
        let by = pick_i64(step, "by")? as u64;
        self.stage.with(|state| state.now += by * HALF_TICK);
        self.stage.take_in();
      },
      // The scheduler's thread made these with the step before them.
      | "Place" | "TaskComes" | "Look" | "Rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe(&self) -> Observed {
    let sent = |(actor, handled): &(ActorRef, Arc<AtomicU64>)| {
      let queued = actor.mailbox_endpoint().map_or(0, |mailbox| mailbox.number_of_messages());
      handled.load(Ordering::SeqCst) as i64 + queued as i64
    };
    let (booking, handed) = self.stage.with(|state| {
      let waiting = |actor| state.handed.get(&actor).map_or(0, |tasks| tasks.len() as i64);
      (state.booking.iter().map(|&thread| thread as i64).collect(), [waiting(0), waiting(1)].into())
    });
    Observed { settled: true, handed, sent: self.actors.iter().map(sent).collect(), booking }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.stage.let_go();
  }
}

#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Phase {
  Idle,
  Looking,
  Noted(IgnoredAny),
  Placed(IgnoredAny),
}

#[derive(Deserialize)]
pub(super) struct Placed {
  pub(super) due: i64,
}

#[derive(Deserialize)]
struct Model {
  now: i64,
  handed: BTreeMap<i64, i64>,
  sent: BTreeMap<i64, i64>,
  wheel: Vec<Placed>,
  phase: BTreeMap<i64, Phase>,
}

/// What the replay compares.
#[derive(Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  /// Whether the model is where the real system comes to rest.
  settled: bool,
  /// The sends that wait on the dispatcher of each actor.
  handed: Vec<i64>,
  sent: Vec<i64>,
  /// The threads between the task they scheduled and the executor's lock.
  booking: BTreeSet<i64>,
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    let scheduler = &model.phase[&(SCHEDULER as i64)];
    let task_comes = matches!(scheduler, Phase::Idle) && model.wheel.iter().any(|task| task.due <= model.now);
    let in_flight = model.phase.values().any(|phase| matches!(phase, Phase::Noted(_) | Phase::Looking));
    let placed = model.phase.iter().filter(|(_, phase)| matches!(phase, Phase::Placed(_)));
    Self {
      settled: !task_comes && !in_flight,
      handed: model.handed.into_values().collect(),
      sent: model.sent.into_values().collect(),
      booking: placed.map(|(&thread, _)| thread).collect(),
    }
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    !self.settled
      || !other.settled
      || (&self.handed, &self.sent, &self.booking) == (&other.handed, &other.sent, &other.booking)
  }
}

#[derive(Default)]
struct BookingDriver(Option<World>);

impl State<BookingDriver> for Observed {
  fn from_driver(driver: &BookingDriver) -> Result<Self> {
    Ok(driver.0.as_ref().ok_or_else(|| io::Error::other("the walk starts with `Init`"))?.observe())
  }
}

impl ReplayDriver for BookingDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["last"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = None;
      self.0 = Some(World::new());
      return Ok(());
    }
    self.0.as_ref().ok_or_else(|| io::Error::other("the walk starts with `Init`"))?.step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for BookingDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

const RUNS: [&str; 13] = [
  "idleActorTest",
  "earlierDeadlineTest",
  "laterDeadlineTest",
  "earlierDeadlineWhileBookingAgainTest",
  "replacedTaskComesTest",
  "stoppedActorTest",
  "earlyLookTest",
  "adjacentDeadlinesTest",
  "otherRunTest",
  "waitingSendTest",
  "turnedOffAfterHandOverTest",
  "stoppedAfterHandOverTest",
  "stoppedActorLeavesItsLookTest",
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_booking_matches_quint_spec() {
  for run in RUNS {
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(
          env!("CARGO_MANIFEST_DIR"),
          &(named_mbt_config(SPEC, run, SEED)),
          BookingDriver::default(),
        )
      } else {
        run_test(BookingDriver::default(), named_mbt_config(SPEC, run, SEED))
      }
    }
    .unwrap_or_else(|error| panic!("{run}: {error:#}"));
  }
  run_mbt_with_step("replayStep", SPEC, "replayStep", SEED, 100, 60, BookingDriver::default());
}

fn held(observed: &Observed, thread: usize) -> bool {
  observed.booking.contains(&(thread as i64))
}

/// The timeouts that came for each actor, delivered or not.
fn came(observed: &Observed) -> Vec<i64> {
  observed.handed.iter().zip(&observed.sent).map(|(handed, sent)| handed + sent).collect()
}

const MUTANTS: &[RunMutant<'_, Observed>] = &[
  // A deadline books no look, as before #36.
  RunMutant {
    name: "no-booking",
    from: "      s' = note(moved, actor, deadline),",
    to: "      s' = moved,",
    run: "idleActorTest",
    at: "SetTimeout",
    differs: |model, rust| !held(model, 0) && held(rust, 0),
  },
  // Any booked look is taken to cover an earlier deadline.
  RunMutant {
    name: "later-look-covers",
    from: "st.at != NONE and st.at <= deadline",
    to: "st.at != NONE",
    run: "earlierDeadlineTest",
    at: "SetTimeout",
    differs: |model, rust| !held(model, 0) && held(rust, 0),
  },
  // A look does not book the next one.
  RunMutant {
    name: "no-next-look",
    from: "else note(s, SCHEDULER, first)",
    to: "else { ...s, phase: s.phase.set(SCHEDULER, Idle) }",
    run: "laterDeadlineTest",
    at: "Look",
    differs: |model, rust| !held(model, SCHEDULER) && held(rust, SCHEDULER),
  },
  // A thread that comes back late cancels the earlier look booked meanwhile.
  RunMutant {
    name: "late-task-wins",
    from: "wheel: s.wheel.filter(t => t.token != token) }",
    to: "wheel: s.wheel.filter(t => t.token != s.token) }",
    run: "earlierDeadlineWhileBookingAgainTest",
    at: "Advance",
    differs: |model, rust| came(model) == [1, 0] && came(rust) == [2, 0],
  },
  // A task that was replaced makes a look of its own.
  RunMutant {
    name: "replaced-task-looks",
    from: "first.token == s.token",
    to: "first.token <= s.token",
    run: "replacedTaskComesTest",
    at: "Place",
    differs: |model, rust| held(model, SCHEDULER) && !held(rust, SCHEDULER),
  },
  // The deadline of a stopped actor stays in the index.
  RunMutant {
    name: "sends-to-a-stopped-actor",
    from: "val left = NONE",
    to: "val left = st.deadline.get(actor)",
    run: "stoppedActorTest",
    at: "Look",
    differs: |model, rust| came(model) == [1, 0] && came(rust) == [0, 0],
  },
  // A look sends deadlines that have not come.
  RunMutant {
    name: "early-look-sends",
    from: "val reading = s.now",
    to: "val reading = s.now + 100",
    run: "earlyLookTest",
    at: "Look",
    differs: |model, rust| came(model) == [0, 1] && came(rust) == [0, 0],
  },
  // A look between two boundaries does not reach the very next one, as a delay
  // would not.
  RunMutant {
    name: "next-look-a-tick-late",
    from: "pure def placedAt(at: int, now: int): int = at",
    to: "pure def placedAt(at: int, now: int): int = if (at > boundary(now) + TICK) at else boundary(now) + TICK",
    run: "adjacentDeadlinesTest",
    at: "Advance",
    differs: |model, rust| came(model) == [1, 0] && came(rust) == [1, 1],
  },
  // The scheduler's thread puts the message in the mailbox itself.
  RunMutant {
    name: "no-hand-over",
    from: "      handed: Actors.mapBy(a => st.handed.get(a) + (if (due.contains(a)) 1 else 0)),",
    to: "      sent: Actors.mapBy(a => st.sent.get(a) + (if (due.contains(a)) 1 else 0)),",
    run: "idleActorTest",
    at: "Look",
    differs: |model, rust| model.sent == [1, 0] && rust.sent == [0, 0] && rust.handed == [1, 0],
  },
  // Turning the timeout off takes back a send that was handed over.
  RunMutant {
    name: "turn-off-takes-the-send-back",
    from: "setting: s.setting.set(actor, NONE), deadline: s.deadline.set(actor, NONE) },\n    last' = TurnOff",
    to: "setting: s.setting.set(actor, NONE), handed: s.handed.set(actor, 0) },\n    last' = TurnOff",
    run: "turnedOffAfterHandOverTest",
    at: "TurnOff",
    differs: |model, rust| model.handed == [0, 0] && rust.handed == [1, 0],
  },
  // A send that comes after the stop still reaches the actor.
  RunMutant {
    name: "stopped-actor-gets-the-send",
    from: "val arrives = s.alive.get(actor)",
    to: "val arrives = true",
    run: "stoppedAfterHandOverTest",
    at: "Deliver",
    differs: |model, rust| model.sent == [1, 0] && rust.sent == [0, 0],
  },
  // An actor that stops while its timeout is on its way does not book again.
  RunMutant {
    name: "stop-books-nothing",
    from: "val checked = if (timeout == NONE) s",
    to: "val checked = if (true) s",
    run: "stoppedAfterHandOverTest",
    at: "StopActor",
    differs: |model, rust| !held(model, 0) && held(rust, 0),
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_booking_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, SEED, MUTANTS, BookingDriver::default);
}
