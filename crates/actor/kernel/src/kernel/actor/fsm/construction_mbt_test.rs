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

//! #1209, #1426, #2761: replays `crates/actor/kernel/specs/interface/fsm_construction_contract.qnt`
//! and `fsm_failed_initialize_timers.qnt` on the constructor of a machine in a
//! real system, via `quint-connect`.
//!
//! A constructor cannot wait for the next step of a walk. So the driver collects
//! the calls of a walk. To see what the last one did, it has a new actor make all
//! of them. The recipe of the actor makes the calls up to the first return, and its
//! `pre_start` the calls up to the second one. A walk that ends in one of the two
//! is looked at there, before the actor goes on.
//!
//! The scheduler of the system is a double that keeps what is reserved, because no
//! time passes in the spec. The delay of a reservation tells which timer it is.

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::result;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::fsm::{Fsm, FsmState, FsmStopReason, FsmView, FSM_TIMER_MAX_DELAY};
use crate::kernel::actor::scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor};
use crate::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::test_support::fsm::FsmHandle;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_run_mutants, named_mbt_config, pick_bool, pick_value, rejected_as_named, run_mbt,
  ChannelBoundary, RunMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/interface/fsm_construction_contract.qnt";
const SEED: &str = "0x1209";
const SAMPLES: usize = 300;
const STEPS: usize = 14;

/// The named timers of the spec and their delays.
const TIMERS: [(&str, Duration); 2] = [("T", Duration::from_secs(60)), ("U", Duration::from_secs(61))];
const STATE_TIMEOUT: Duration = Duration::from_secs(62);

type Machine = Fsm<i32, ()>;

/// A call of the spec.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Call {
  StartTimer(String),
  RefuseTimer(String),
  CancelTimer(String),
  OnTermination,
  OnTransition,
  When { state: i32, has_timeout: bool },
  StartWith(i32),
  Initialize,
  Return,
  Throw,
  Stop,
}

impl Call {
  fn of(step: &dyn StepView) -> Result<Self> {
    Ok(match step.action_taken() {
      | "StartTimer" => Self::StartTimer(pick_value(step, "name")?),
      | "RefuseTimer" => Self::RefuseTimer(pick_value(step, "name")?),
      | "CancelTimer" => Self::CancelTimer(pick_value(step, "name")?),
      | "OnTermination" => Self::OnTermination,
      | "OnTransition" => Self::OnTransition,
      | "When" => Self::When { state: pick_value(step, "state")?, has_timeout: pick_bool(step, "hasTimeout")? },
      | "StartWith" => Self::StartWith(pick_value(step, "state")?),
      | "Initialize" => Self::Initialize,
      | "Return" => Self::Return,
      | "Throw" => Self::Throw,
      | "Stop" => Self::Stop,
      | other => return Err(io::Error::other(format!("unexpected call `{other}`")).into()),
    })
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Phase {
  Constructor,
  PreStart,
  Running,
  Stopped,
  Failed,
}

/// What the replay compares after each call.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecState")]
struct Seen {
  phase: Phase,
  /// The current state, zero for none. The handle shows none of an actor that has
  /// ended.
  state: Option<i64>,
  /// Whether the machine holds a state timeout, as `isStateTimerActive` says. A
  /// start that fails leaves no machine to ask.
  has_timeout: Option<bool>,
  timers: BTreeSet<String>,
  timeouts: usize,
  /// The two states and the number of each transition handler that heard the last
  /// call, in their order.
  moves: Vec<(i64, i64, usize)>,
  /// The state, the number of the termination handler, and the reason.
  ends: Vec<(i64, usize, String)>,
}

#[derive(Deserialize)]
struct SpecState {
  world: SpecWorld,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecWorld {
  phase: Phase,
  state: i64,
  timers: BTreeSet<String>,
  timeouts: usize,
  timeout_future: String,
  moves: Vec<SpecMove>,
  ends: Vec<SpecEnd>,
}

#[derive(Deserialize)]
struct SpecMove {
  state: i64,
  handlers: usize,
}

#[derive(Deserialize)]
struct SpecEnd {
  state: i64,
  handler: usize,
  reason: String,
}

impl From<SpecState> for Seen {
  fn from(SpecState { world }: SpecState) -> Self {
    let heard = |SpecMove { state, handlers }| (1..=handlers).map(move |handler| (state, state, handler));
    Self {
      phase: world.phase,
      state: (!matches!(world.phase, Phase::Stopped | Phase::Failed)).then_some(world.state),
      has_timeout: (world.phase != Phase::Failed).then(|| world.timeout_future != "none"),
      timers: world.timers,
      timeouts: world.timeouts,
      moves: world.moves.into_iter().flat_map(heard).collect(),
      ends: world.ends.into_iter().map(|end| (end.state, end.handler, end.reason)).collect(),
    }
  }
}

/// A reservation that stands until it is cancelled.
#[derive(Default)]
struct Reservation(AtomicBool);

impl Cancellable for Reservation {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::SeqCst)
  }
}

/// A scheduler that notes the delays of its tasks and runs none of them.
#[derive(Default)]
struct HeldScheduler(Mutex<Vec<(Duration, Arc<Reservation>)>>);

impl HeldScheduler {
  fn standing(&self, delay: Duration) -> usize {
    self.0.lock().iter().filter(|(reserved, task)| *reserved == delay && !task.is_cancelled()).count()
  }

  fn reserve(&self, delay: Duration) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    if delay > FSM_TIMER_MAX_DELAY {
      return Err(ScheduleError::DelayTooLong(format!("{delay:?} is too long")));
    }
    let reservation = Arc::new(Reservation::default());
    self.0.lock().push((delay, Arc::clone(&reservation)));
    Ok(reservation)
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.reserve(delay)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.reserve(initial_delay)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> result::Result<Arc<dyn Cancellable>, ScheduleError> {
    self.reserve(initial_delay)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

/// What a handler heard, each with the position of the call.
type Heard<T> = Mutex<Vec<(usize, T)>>;

/// The calls of a walk, and what became of them on one actor.
struct Walk {
  calls: Vec<Call>,
  /// The position of the last call that was made.
  at: AtomicUsize,
  moves: Heard<(i64, i64, usize)>,
  ends: Heard<(i64, usize, String)>,
  scheduler: Arc<HeldScheduler>,
  handle: FsmHandle<i32, ()>,
  /// What the last call did, when the recipe or `pre_start` made it.
  seen: Mutex<Option<Seen>>,
}

fn delay_of(timer: &str) -> Duration {
  TIMERS.into_iter().find(|(name, _)| *name == timer).expect("a timer of the spec").1
}

impl Walk {
  fn new(calls: &[Call]) -> Self {
    Self {
      calls: calls.to_vec(),
      at: AtomicUsize::new(0),
      moves: Mutex::default(),
      ends: Mutex::default(),
      scheduler: Arc::default(),
      handle: FsmHandle::new(),
      seen: Mutex::default(),
    }
  }

  fn returns(&self) -> usize {
    self.calls.iter().filter(|call| **call == Call::Return).count()
  }

  /// Makes the calls from position `first` up to the next return.
  fn make_calls(self: &Arc<Self>, first: usize, fsm: &mut Machine, context: &mut ActorContext<'_>) {
    for (at, call) in self.calls.iter().enumerate().skip(first) {
      self.at.store(at, Ordering::SeqCst);
      let number = self.calls[..=at].iter().filter(|made| *made == call).count();
      match call {
        | Call::StartTimer(name) => {
          fsm.start_single_timer(name, Message::new(()), delay_of(name)).expect("the scheduler takes the timer")
        },
        | Call::RefuseTimer(name) => {
          fsm
            .start_single_timer(name, Message::new(()), FSM_TIMER_MAX_DELAY + Duration::from_millis(10))
            .expect("the class passes the refusal on");
        },
        | Call::CancelTimer(name) => fsm.cancel_timer(name),
        | Call::OnTermination => {
          let walk = Arc::clone(self);
          fsm.on_termination(move |_context, reason, state, _data| {
            let reason = match reason {
              | FsmStopReason::Normal => "normal",
              | FsmStopReason::Shutdown => "shutdown",
              | FsmStopReason::Failure(_) => "failure",
            };
            let end = (i64::from(*state), number, String::from(reason));
            walk.ends.lock().push((walk.at.load(Ordering::SeqCst), end));
          });
        },
        | Call::OnTransition => {
          let walk = Arc::clone(self);
          fsm.on_transition(move |_context, from, to| {
            let heard = (i64::from(*from), i64::from(*to), number);
            walk.moves.lock().push((walk.at.load(Ordering::SeqCst), heard));
          });
        },
        | Call::When { state, has_timeout } => {
          let timeout = has_timeout.then_some(STATE_TIMEOUT);
          let stays = |_: &mut ActorContext<'_>, _: &FsmView<'_, i32>, _: &Message, _: &()| Ok(Some(FsmState::stay()));
          fsm.when_with_state_timeout(*state, timeout, stays);
        },
        | Call::StartWith(state) => fsm.start_with(*state, ()),
        | Call::Initialize => fsm.initialize(context).expect("the machine enters its first state"),
        | Call::Throw => panic!("the class throws"),
        | Call::Return | Call::Stop => return,
      }
    }
  }

  fn construct(self: &Arc<Self>, context: &mut ActorContext<'_>) -> Class {
    let mut fsm = Fsm::new(context);
    self.make_calls(0, &mut fsm, context);
    fsm.attach_handle(self.handle.clone());
    if self.returns() == 0 {
      *self.seen.lock() = Some(self.look(Phase::Constructor));
    }
    Class { fsm, walk: Arc::clone(self) }
  }

  /// What the last call did.
  fn look(&self, phase: Phase) -> Seen {
    fn of_the_last<T: Clone>(heard: &Heard<T>, last: usize) -> Vec<T> {
      heard.lock().iter().filter(|(at, _)| *at == last).map(|(_, heard)| heard.clone()).collect()
    }
    let at = self.at.load(Ordering::SeqCst);
    let is_standing = |(_, delay): &(&str, Duration)| self.scheduler.standing(*delay) > 0;
    Seen {
      phase,
      state: (!matches!(phase, Phase::Stopped | Phase::Failed)).then(|| self.handle.state_name().map_or(0, i64::from)),
      has_timeout: (phase != Phase::Failed).then(|| self.handle.is_state_timer_active()),
      timers: TIMERS.into_iter().filter(is_standing).map(|(name, _)| String::from(name)).collect(),
      timeouts: self.scheduler.standing(STATE_TIMEOUT),
      moves: of_the_last(&self.moves, at),
      ends: of_the_last(&self.ends, at),
    }
  }
}

/// The class of the machine, which goes on with its calls in `pre_start`.
struct Class {
  fsm: Machine,
  walk: Arc<Walk>,
}

impl Actor for Class {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.fsm.pre_start(context)?;
    if let Some(returned) = self.walk.calls.iter().position(|call| *call == Call::Return) {
      self.walk.make_calls(returned + 1, &mut self.fsm, context);
    }
    if self.walk.returns() == 1 {
      *self.walk.seen.lock() = Some(self.walk.look(Phase::PreStart));
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    self.fsm.receive(context, message)
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.fsm.post_stop_with_context(context)
  }
}

/// Has a new actor make all of `calls`, and answers what the last one did.
fn play(calls: &[Call]) -> Seen {
  let walk = Arc::new(Walk::new(calls));
  let held = Arc::clone(&walk.scheduler);
  let supplied = SchedulerSetup::new(move |_, _, _| Arc::clone(&held) as Arc<dyn Scheduler>);
  let setup = ActorSystemSetup::empty().with_setup(supplied);
  let mut system = ActorSystem::with_setup("FsmConstruction", Arc::new(ChannelBoundary::new()), setup);
  let made = Arc::clone(&walk);
  let actor = system.actor_of(Props::with_context(move |context| made.construct(context)));
  system.run_until_idle();
  let has_started = !system.is_actor_terminated(&actor);
  if calls.last() == Some(&Call::Stop) {
    walk.at.store(calls.len() - 1, Ordering::SeqCst);
    system.stop(&actor);
    system.run_until_idle();
  }
  let phase = match (has_started, system.is_actor_terminated(&actor)) {
    | (false, _) => Phase::Failed,
    | (true, true) => Phase::Stopped,
    | (true, false) => Phase::Running,
  };
  let inside = walk.seen.lock().take();
  let seen = inside.unwrap_or_else(|| walk.look(phase));
  drop(system.terminate());
  system.run_until_idle();
  seen
}

#[derive(Default)]
struct ConstructionDriver {
  calls: Vec<Call>,
}

impl State<ConstructionDriver> for Seen {
  fn from_driver(driver: &ConstructionDriver) -> Result<Self> {
    Ok(play(&driver.calls))
  }
}

impl ReplayDriver for ConstructionDriver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["last"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.calls.clear();
    } else {
      self.calls.push(Call::of(step)?);
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ConstructionDriver {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_construction_matches_quint_spec() {
  run_mbt("fsm_construction", SPEC, None, SEED, SAMPLES, STEPS, ConstructionDriver::default());
  for run in [
    "lateHandlerIsNotCalledTest",
    "earlyHandlerHearsTheFailureTest",
    "initializeInPreStartIsReportedTest",
    "startWithForgetsTheFailureTest",
    "timersWithoutInitializeTest",
    "timersAfterAFailedInitializeStandTest",
    "stopAfterAFailedInitializeKeepsLaterTimersTest",
    "longStartKeepsEarlierTimersTest",
    "refusedStartTakesTheOldTimerBackTest",
    "failedInitializeBeforeLongStartIsHeardTest",
    "lateTransHandlerIsNotCalledTest",
    "lateStateTimeoutIsNotArmedTest",
    "lateStartWithKeepsInitialStateTest",
    "throwKeepsWhatTheConstructorDidTest",
    "secondInitializeArmsAnotherTimeoutTest",
    "endedStateIsEnteredSilentlyTest",
  ] {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(named_mbt_config(SPEC, run, SEED)),
        ConstructionDriver::default(),
      )
    } else {
      run_test(ConstructionDriver::default(), named_mbt_config(SPEC, run, SEED))
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
}

/// The machine rejects the run of a broken version after the call `at`, where
/// `differs(model, machine)` holds.
fn rejected(run: &str, at: &str, differs: fn(&Seen, &Seen) -> bool) -> result::Result<(), String> {
  rejected_as_named(run, ConstructionDriver::default(), Some(at), differs, |observed| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_mbt_config(SPEC, run, SEED)), observed)
    } else {
      run_test(observed, named_mbt_config(SPEC, run, SEED))
    }
  })
}

fn timers<const N: usize>(names: [&str; N]) -> BTreeSet<String> {
  names.into_iter().map(String::from).collect()
}

fn failure_in_state_1() -> Vec<(i64, usize, String)> {
  vec![(1, 1, String::from("failure"))]
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_construction_rejects_each_mutant() {
  assert_all_rejected([
    rejected("bugTimersWaitTest", "StartTimer", |model, machine| {
      model.timers.is_empty() && machine.timers == timers(["T"])
    }),
    rejected("bugInitializeWaitsTest", "Initialize", |model, machine| {
      model.moves.is_empty() && model.timeouts == 0 && machine.moves == [(1, 1, 1)] && machine.timeouts == 1
    }),
    rejected("bugLateHandlerTest", "Return", |model, machine| {
      model.ends == failure_in_state_1() && machine.ends.is_empty()
    }),
    rejected("bugLateTransHandlerTest", "Return", |model, machine| {
      model.moves == [(1, 1, 1)] && machine.moves.is_empty()
    }),
    rejected("bugLateStateTimeoutTest", "Return", |model, machine| model.timeouts == 1 && machine.timeouts == 0),
    rejected("bugLateStartWithTest", "Return", |model, machine| model.moves == [(2, 2, 1)] && machine.moves.is_empty()),
    rejected("bugLateInitializeUnreportedTest", "Initialize", |model, machine| {
      model.ends.is_empty() && machine.ends == failure_in_state_1()
    }),
    rejected("bugKeepsTimersTest", "Initialize", |model, machine| {
      model.timers == timers(["T"]) && machine.timers.is_empty()
    }),
    rejected("bugStopEndsLaterTimersTest", "Stop", |model, machine| {
      model.timers.is_empty() && machine.timers == timers(["U"])
    }),
    rejected("bugLongDropsEarlierTest", "RefuseTimer", |model, machine| {
      model.timers.is_empty() && machine.timers == timers(["T"])
    }),
    rejected("bugStartWithKeepsTheReasonTest", "Stop", |model, machine| {
      model.ends.is_empty() && machine.ends == [(1, 1, String::from("shutdown"))]
    }),
    rejected("bugEndedStateIsHeardTest", "Initialize", |model, machine| {
      model.moves == [(1, 1, 1)] && machine.moves.is_empty()
    }),
    rejected("bugTimeoutReplacesTheLastTest", "Initialize", |model, machine| {
      model.timeouts == 1 && machine.timeouts == 2
    }),
  ]);
}

const FAILED_INITIALIZE_TIMERS: &str =
  "../../crates/actor/kernel/specs/interface/fsm_failed_initialize_timers_contract.qnt";

/// What the replay of `fsm_failed_initialize_timers.qnt` compares.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TimersLeft {
  phase: i64,
  registered: BTreeSet<String>,
}

#[derive(Default)]
struct FailedInitializeTimersDriver {
  calls: Vec<Call>,
}

impl ReplayDriver for FailedInitializeTimersDriver {
  type State = TimersLeft;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => self.calls = vec![Call::StartWith(1)],
      | "StartT" => self.calls.push(Call::StartTimer(String::from("T"))),
      | "StartU" => self.calls.push(Call::StartTimer(String::from("U"))),
      | "CancelT" => self.calls.push(Call::CancelTimer(String::from("T"))),
      | "InitMissing" => self.calls.push(Call::Initialize),
      | "Start" => self.calls.extend([Call::Return, Call::Return]),
      | "Stop" => self.calls.push(Call::Stop),
      | other => return Err(io::Error::other(format!("unexpected failed initialize action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FailedInitializeTimersDriver {
  type State = TimersLeft;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<FailedInitializeTimersDriver> for TimersLeft {
  fn from_driver(driver: &FailedInitializeTimersDriver) -> Result<Self> {
    let Seen { phase, timers, .. } = play(&driver.calls);
    let phase = match phase {
      | Phase::Constructor => 0,
      | Phase::Running => 1,
      | Phase::Stopped => 2,
      | Phase::PreStart | Phase::Failed => return Err(io::Error::other(format!("no such phase: {phase:?}")).into()),
    };
    Ok(Self { phase, registered: timers })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_failed_initialize_timers_matches_quint_spec() {
  for run in ["timersAfterAFailedInitializeStandTest", "stopAfterAFailedInitializeKeepsLaterTimersTest"] {
    let config = named_mbt_config(FAILED_INITIALIZE_TIMERS, run, SEED);
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, FailedInitializeTimersDriver::default())
    } else {
      run_test(FailedInitializeTimersDriver::default(), config)
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_failed_initialize_timers_rejects_each_mutant() {
  assert_rejects_run_mutants::<FailedInitializeTimersDriver>(
    FAILED_INITIALIZE_TIMERS,
    SEED,
    &[
      RunMutant {
        name: "keep-timers-started-before-initialize",
        from: "action initMissing = initializeWith(false)",
        to: "action initMissing = initializeWith(true)",
        run: "timersAfterAFailedInitializeStandTest",
        at: "InitMissing",
        differs: |model, rust| model.registered == timers(["T"]) && rust.registered.is_empty(),
      },
      RunMutant {
        name: "stop-cancels-timers-started-after-initialize",
        from: "action stop = stopWith(false)",
        to: "action stop = stopWith(true)",
        run: "stopAfterAFailedInitializeKeepsLaterTimersTest",
        at: "Stop",
        differs: |model, rust| model.registered.is_empty() && rust.registered == timers(["U"]),
      },
    ],
    FailedInitializeTimersDriver::default,
  );
}
