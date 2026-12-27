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

//! Replays `crates/actor/kernel/specs/impl/router_deadline_booking_impl.qnt` on a real
//! system whose default dispatcher has threads and which nobody drives (#2409),
//! and on one that only the replay drives (#2635).
//!
//! The replay of `receive_timeout_booking.qnt` explains the stage: it lets one
//! thread of the system run at a time, holds each dispatcher's tasks until the
//! replay runs them, and holds a thread between the task it put on the
//! scheduler and the executor's lock.
//!
//! The first request of the model sets its deadline through
//! `arm_scatter_gather_timeout`, and the second one through
//! `arm_router_deadline` with a dispatcher, as the routers do. The expiry of
//! the second one sets another deadline, as the interval of tail chopping does.
//! The routers themselves run in `router_deadline_pool_test.rs` and in
//! `hand_driven_router_deadline_test.rs`.
//!
//! The system driven by hand has the clock of the replay and no threads, so the
//! replay needs no stage there. `drive` is `ActorSystem::run_until_idle`.

use std::boxed::Box;
use std::collections::{BTreeMap, BTreeSet};
use std::format;
use std::io;
use std::result;
use std::string::String;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc as StdArc, Mutex};
use std::time::Duration;
use std::vec::Vec;

use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config as WalkConfig, RunConfig};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::receive_timeout_booking_mbt_test::{staged_system, Phase, Stage, BYSTANDER, HALF_TICK, TICK};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::FnSchedulerTask;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use crate::kernel::executor::executor_value::SharedTables;
use crate::kernel::executor::ScatterGatherTimeoutKey;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{
  assert_rejects_run_mutants, named_mbt_config, pick_bool, pick_i64, resolve_seed, ChannelBoundary, RunMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/router_deadline_booking_impl.qnt";
const SEED: &str = "0x2409";
const ASKER: usize = 0;
const POOL: usize = 1;
const INTERVAL: Duration = Duration::from_millis(2 * TICK);
const BYSTANDER_DISPATCHER: &str = "bystander";

/// A request of the model: the deadline it waits for, and what its expiries
/// did.
#[derive(Default)]
struct Request {
  key: Mutex<Option<ScatterGatherTimeoutKey>>,
  left: AtomicU64,
  expired: AtomicU64,
  /// Whether a dispatcher runs the expiries.
  dispatched: bool,
  by_hand: bool,
}

impl Request {
  fn arm(self: &StdArc<Self>, shared: &Weak<SharedTables>, within: Duration) {
    let tables = shared.upgrade().expect("the system runs");
    let (request, shared) = (StdArc::clone(self), shared.clone());
    let expire = Box::new(move || {
      request.expired.fetch_add(1, Ordering::SeqCst);
      if request.left.swap(0, Ordering::SeqCst) > 0 {
        request.arm(&shared, INTERVAL);
      }
    });
    let armed = if self.dispatched {
      let context = if self.by_hand { tables.default_task_executor() } else { tables.execution_context() };
      tables.arm_router_deadline(within, Some(&context), expire)
    } else {
      tables.arm_scatter_gather_timeout(within, expire)
    };
    // The end of the system runs an expiry whose job still waits, and takes no
    // deadline any more.
    let key = match armed {
      | Err(None) => return,
      | armed => armed.expect("the deadline is set"),
    };
    // A thread that was held here comes back after an expiry may have set the
    // next deadline. Its key is the older one then, and the routers drop it too.
    let mut newest = self.key.lock().expect("lock the key");
    if newest.is_none_or(|known| known < key) {
      *newest = Some(key);
    }
  }
}

struct Nothing;

impl Actor for Nothing {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

fn requests(by_hand: bool) -> [StdArc<Request>; 2] {
  [false, true].map(|dispatched| StdArc::new(Request { dispatched, by_hand, ..Request::default() }))
}

fn tables(system: &ActorSystem) -> Weak<SharedTables> {
  system.dead_letters().dead_letters_owner().expect("the system's dead letters").clone()
}

fn asked_within(step: &dyn StepView) -> Result<Duration> {
  Ok(Duration::from_millis(pick_i64(step, "delay")? as u64 * TICK))
}

fn expired(requests: &[StdArc<Request>; 2]) -> Vec<i64> {
  requests.iter().map(|request| request.expired.load(Ordering::SeqCst) as i64).collect()
}

fn waiting(tables: &Weak<SharedTables>) -> usize {
  let tables = tables.upgrade().expect("the system runs");
  tables.inner.with(|state| state.scheduled_router_deadlines.len())
}

#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().expect("lock the time")
  }
}

/// A system that only `drive` moves.
struct DrivenWorld {
  system: ActorSystem,
  clock: Arc<HandClock>,
  requests: [StdArc<Request>; 2],
}

impl DrivenWorld {
  fn new() -> Self {
    let clock = Arc::new(HandClock::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("RouterDeadlineDriven", Arc::new(ChannelBoundary::new()), setup);
    system.run_until_idle();
    // Pekko's wheel counts its ticks from the creation of the scheduler
    // (`LightArrayRevolverScheduler.scala:218`), and this one from its first task.
    let nothing = Arc::new(FnSchedulerTask::new(|| {}));
    let first = system.scheduler().schedule_once(Duration::from_millis(TICK), nothing, system.default_task_executor());
    first.expect("the scheduler takes a task").cancel();
    Self { system, clock, requests: requests(true) }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let tables = tables(&self.system);
    match step.action_taken() {
      | "Arm" => {
        let request = pick_i64(step, "request")?;
        let asked = &self.requests[request as usize];
        asked.left.store(request as u64, Ordering::SeqCst);
        asked.arm(&tables, asked_within(step)?);
      },
      | "Reply" => {
        let request = &self.requests[pick_i64(step, "request")? as usize];
        let key = request.key.lock().expect("lock the key").take().expect("the request waits");
        assert!(tables.upgrade().expect("the system runs").cancel_scatter_gather_timeout(key), "the reply wins");
      },
      | "Drive" => self.system.run_until_idle(),
      | "Advance" => {
        let by = Duration::from_millis(pick_i64(step, "by")? as u64 * HALF_TICK);
        *self.clock.0.lock().expect("lock the time") += by;
      },
      | "Rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe(&self) -> Observed {
    let waiting = waiting(&tables(&self.system));
    Observed { settled: true, expired: expired(&self.requests), waiting, jobs: 0, booking: BTreeSet::new() }
  }
}

/// The system of a walk.
enum Replayed {
  OnThreads(World),
  Driven(DrivenWorld),
}

struct World {
  system: ActorSystem,
  stage: StdArc<Stage>,
  requests: [StdArc<Request>; 2],
  bystander: ActorRef,
}

impl World {
  fn new() -> Self {
    let stage = StdArc::new(Stage::default());
    let dispatchers = [(DEFAULT_DISPATCHER_ID, POOL), (BYSTANDER_DISPATCHER, BYSTANDER)];
    let mut system = staged_system("RouterDeadlineBooking", &stage, &dispatchers);
    let bystander = system.actor_of(Props::new(|| Nothing).with_dispatcher(BYSTANDER_DISPATCHER));
    for thread in [POOL, BYSTANDER, POOL] {
      stage.run(thread, false);
    }
    // Nobody drives the system from here on.
    stage.wait_until("the scheduler's thread sleeps", |state| state.asleep);
    let requests = requests(false);
    Self { system, stage, requests, bystander }
  }

  fn step(&self, step: &dyn StepView) -> Result {
    let request = || pick_i64(step, "request").map(|index| StdArc::clone(&self.requests[index as usize]));
    let tables = tables(&self.system);
    match step.action_taken() {
      | "Arm" => {
        let (asked, within) = (request()?, asked_within(step)?);
        asked.left.store(pick_i64(step, "request")? as u64, Ordering::SeqCst);
        self.stage.run_on(ASKER, true, move || asked.arm(&tables, within));
        self.stage.take_in();
      },
      | "Reply" => {
        let key = request()?.key.lock().expect("lock the key").take().expect("the request waits");
        self.stage.run_on(ASKER, true, move || {
          assert!(tables.upgrade().expect("the system runs").cancel_scatter_gather_timeout(key), "the reply wins");
        });
        self.stage.take_in();
      },
      | "RunJob" => {
        let job = self.stage.with(|state| state.tasks.entry(POOL).or_default().remove(0));
        self.stage.run_on(POOL, true, move || job.run());
        self.stage.take_in();
      },
      | "OtherRun" => {
        self.bystander.tell("run", self.system.dead_letters());
        self.stage.run(BYSTANDER, true);
        self.stage.take_in();
      },
      | "Refuse" => {
        let refuses = pick_bool(step, "refuses")?;
        self.stage.with(|state| if refuses { state.refusing.insert(POOL) } else { state.refusing.remove(&POOL) });
      },
      | "Keep" => self.stage.release(pick_i64(step, "thread")? as usize),
      | "Advance" => {
        let by = pick_i64(step, "by")? as u64;
        self.stage.with(|state| state.now += by * HALF_TICK);
        self.stage.take_in();
      },
      // The threads made these with the step before them.
      | "Place" | "TaskComes" | "Rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe(&self) -> Observed {
    let (booking, jobs) = self.stage.with(|state| {
      let booking = state.booking.iter().map(|&thread| thread as i64).collect();
      (booking, state.tasks.get(&POOL).map_or(0, Vec::len))
    });
    let waiting = waiting(&tables(&self.system));
    Observed { settled: true, expired: expired(&self.requests), waiting, jobs, booking }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.stage.let_go();
    drop(self.system.terminate_and_run());
  }
}

#[derive(Deserialize)]
struct Row {
  id: i64,
}

#[derive(Deserialize)]
struct Task {
  id: i64,
  due: i64,
}

/// What the contract of the model keeps of the expiries.
#[derive(Deserialize)]
struct Seen {
  expired: BTreeMap<i64, i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  by_hand: bool,
  now: i64,
  rows: BTreeMap<i64, Row>,
  wheel: BTreeMap<i64, Task>,
  phases: BTreeMap<i64, Phase>,
  jobs: Vec<i64>,
  seen: Seen,
}

/// What the replay compares.
#[derive(Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  /// Whether the model is where the real system comes to rest.
  settled: bool,
  expired: Vec<i64>,
  /// How many deadlines have not ended.
  waiting: usize,
  /// How many tasks the default dispatcher holds.
  jobs: usize,
  /// The threads between the task they scheduled and the executor's lock.
  booking: BTreeSet<i64>,
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    let task_comes = !model.by_hand && model.wheel.values().any(|task| task.id >= 0 && task.due <= model.now);
    let in_flight = model.phases.values().any(|phase| matches!(phase, Phase::Noted(_)));
    let placed = model.phases.iter().filter(|(_, phase)| matches!(phase, Phase::Placed(_)));
    Self {
      settled: !task_comes && !in_flight,
      expired: model.seen.expired.into_values().collect(),
      waiting: model.rows.values().filter(|row| row.id >= 0).count(),
      jobs: model.jobs.len(),
      booking: placed.map(|(&thread, _)| thread).collect(),
    }
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    !self.settled
      || !other.settled
      || (&self.expired, self.waiting, self.jobs, &self.booking)
        == (&other.expired, other.waiting, other.jobs, &other.booking)
  }
}

#[derive(Default)]
struct BookingDriver(Option<Replayed>);

impl State<BookingDriver> for Observed {
  fn from_driver(driver: &BookingDriver) -> Result<Self> {
    match driver.0.as_ref().ok_or_else(|| io::Error::other("the walk starts with `Init`"))? {
      | Replayed::OnThreads(world) => Ok(world.observe()),
      | Replayed::Driven(world) => Ok(world.observe()),
    }
  }
}

impl ReplayDriver for BookingDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["state"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = None;
      let by_hand = pick_bool(step, "byHand")?;
      self.0 = Some(if by_hand { Replayed::Driven(DrivenWorld::new()) } else { Replayed::OnThreads(World::new()) });
      return Ok(());
    }
    match self.0.as_mut().ok_or_else(|| io::Error::other("the walk starts with `Init`"))? {
      | Replayed::OnThreads(world) => world.step(step),
      | Replayed::Driven(world) => world.step(step),
    }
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

const RUNS: [&str; 10] = [
  "idleSystemTest",
  "nextIntervalTest",
  "replyBeforeDeadlineTest",
  "adjacentDeadlinesTest",
  "betweenTicksTest",
  "replyBeforeJobTest",
  "refusedDeadlineTest",
  "taskBeforeHandleTest",
  "drivenDeadlinesTest",
  "lateReplyBeforeDriveTest",
];

/// Replays random walks from `begin`. The `init` of the spec is the start of its
/// induction, which no real system can take up.
fn replay_walks() -> Result {
  let config = WalkConfig {
    test_name: String::from("replayStep"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: Some(String::from("begin")),
      step: Some(String::from("replayStep")),
      max_samples: Some(100),
      max_steps: Some(60),
      seed: resolve_seed(SEED),
    },
  };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, BookingDriver::default())
  } else {
    run_test(BookingDriver::default(), config)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_deadline_booking_matches_quint_spec() {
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
  replay_walks().unwrap_or_else(|error| panic!("replayStep: {error:#}"));
}

const MUTANTS: &[RunMutant<'_, Observed>] = &[
  // A deadline books no task, as before #2409.
  RunMutant {
    name: "no-booking",
    from: "phases: s.phases.set(thread, Noted({ request: request, id: s.nextId, delay: delay })),",
    to: "phases: s.phases,",
    run: "idleSystemTest",
    at: "Arm",
    differs: |model, rust| model.booking.is_empty() && rust.booking.contains(&(ASKER as i64)),
  },
  // The expiry of a scatter-gather ask goes to a dispatcher.
  RunMutant {
    name: "scatter-gather-on-a-dispatcher",
    from: "else if (request == 0) SCHEDULER else POOL",
    to: "else POOL",
    run: "idleSystemTest",
    at: "TaskComes",
    differs: |model, rust| (model.expired[0], model.jobs) == (0, 1) && (rust.expired[0], rust.jobs) == (1, 0),
  },
  // The scheduler's thread runs the expiry of tail chopping itself.
  RunMutant {
    name: "tail-chopping-on-the-scheduler",
    from: "else if (request == 0) SCHEDULER else POOL",
    to: "else SCHEDULER",
    run: "nextIntervalTest",
    at: "Place",
    differs: |model, rust| (model.expired[1], model.jobs) == (1, 0) && (rust.expired[1], rust.jobs) == (0, 1),
  },
  // A task that is set at a boundary does not reach the very next one.
  RunMutant {
    name: "a-tick-late",
    from: "due: boundary(state.now + note.delay)",
    to: "due: boundary(state.now + note.delay) + TICK",
    run: "adjacentDeadlinesTest",
    at: "Advance",
    differs: |model, rust| model.expired[0] == 0 && rust.expired[0] == 1,
  },
  // A refused deadline waits for a later run.
  RunMutant {
    name: "refused-deadline-waits",
    from:
      "{ ...withoutRow(rest, request), seen: contract::loses(state.seen, request, state.refuses) }",
    to: "{ ...rest, seen: contract::loses(state.seen, request, state.refuses) }",
    run: "refusedDeadlineTest",
    at: "TaskComes",
    differs: |model, rust| (model.waiting, model.jobs) == (rust.waiting + 1, 0),
  },
  // The run of another actor expires what is due. The states are compared once
  // the next interval is on the scheduler.
  RunMutant {
    name: "other-run-expires",
    from: "action otherRun: bool = all { not(state.byHand), state' = state, lastAction' = OtherRun }",
    to: "action otherRun: bool = all { not(state.byHand), state' = expire(state, 1, POOL), lastAction' = OtherRun }",
    run: "replyBeforeJobTest",
    at: "Place",
    differs: |model, rust| model.expired[1] == 1 && rust.expired[1] == 0,
  },
  // A reply after the deadline loses.
  RunMutant {
    name: "late-reply-loses",
    from:
      "state' = { ...withoutTask(withoutRow(state, request), request), seen: contract::answers(state.seen, request) },",
    to: "state' = if (state.rows.get(request).deadline <= state.now) { ...expire(state, request, POOL), phases: state.phases }
      else { ...withoutTask(withoutRow(state, request), request), seen: contract::answers(state.seen, request) },",
    run: "replyBeforeJobTest",
    at: "Reply",
    differs: |model, rust| model.expired[1] == 1 && rust.expired[1] == 0,
  },
  // A drive leaves the deadlines that are due where they are.
  RunMutant {
    name: "drive-expires-nothing",
    from: "state' = driven(driven(state, 0), 1),",
    to: "state' = state,",
    run: "drivenDeadlinesTest",
    at: "Drive",
    differs: |model, rust| model.expired == [0, 0] && rust.expired == [1, 1],
  },
  // In a system driven by hand, a reply after the deadline loses, as in the table
  // of the executor before #2635.
  RunMutant {
    name: "late-reply-loses-by-hand",
    from:
      "state' = { ...withoutTask(withoutRow(state, request), request), seen: contract::answers(state.seen, request) },",
    to: "state' = if (state.rows.get(request).deadline <= state.now) { ...expire(state, request, ASKER), phases: state.phases }
      else { ...withoutTask(withoutRow(state, request), request), seen: contract::answers(state.seen, request) },",
    run: "lateReplyBeforeDriveTest",
    at: "Reply",
    differs: |model, rust| (model.expired[0], rust.expired[0]) == (1, 0),
  },
  // A job takes whatever deadline its request has now, compared as above.
  RunMutant {
    name: "job-expires-a-newer-deadline",
    from: "if (state.rows.get(1).id == state.jobs.head())",
    to: "if (pending(state, 1))",
    run: "replyBeforeJobTest",
    at: "Place",
    differs: |model, rust| model.expired[1] == 1 && rust.expired[1] == 0,
  },
  // The deadline of an answered request stays.
  RunMutant {
    name: "reply-keeps-the-deadline",
    from:
      "state' = { ...withoutTask(withoutRow(state, request), request), seen: contract::answers(state.seen, request) },",
    to: "state' = { ...state, seen: contract::answers(state.seen, request) },",
    run: "replyBeforeDeadlineTest",
    at: "Reply",
    differs: |model, rust| model.waiting == 1 && rust.waiting == 0,
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_deadline_booking_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, SEED, MUTANTS, BookingDriver::default);
}
