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

//! Replays crates/actor/kernel/specs/interface/timer_start_refusal_contract.qnt on the timers of a
//! classic and of a typed actor (#3040). The system keeps its own scheduler, which refuses a period
//! of zero and a delay that is too long. Only its clock is moved by hand.

use std::{
  collections::BTreeSet,
  io, mem,
  result::Result as StdResult,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::configuration::LoggingSettings,
    logging::{Error as LoggedError, LogLevel, LoggersSetup},
    scheduler::ScheduleError,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy as ClassicStrategy},
    Actor, ActorContext, Props as ClassicProps,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  timer::TimerScheduler,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SEED};

const SPEC: &str = "../../actor/kernel/specs/interface/timer_start_refusal_contract.qnt";
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (80, 7);

const PERIOD: Duration = Duration::from_millis(100);
const TOO_LONG: Duration = Duration::from_secs(1 << 40);
/// The tick of the scheduler's wheel.
const TICK: Duration = Duration::from_millis(10);
/// Every timer comes due at least once in this time, however the wheel rounds.
const TICKS_OF_AN_ELAPSE: usize = 20;

const KEYS: [&str; 2] = ["first", "second"];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Key {
  First,
  Second,
}

impl Key {
  const fn name(self) -> &'static str {
    match self {
      | Self::First => KEYS[0],
      | Self::Second => KEYS[1],
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Mode {
  Single,
  FixedDelay,
  FixedDelayWithInitial,
  FixedRate,
  FixedRateWithInitial,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  #[default]
  Accepted,
  InvalidPeriod,
  DelayTooLong,
}

impl Answer {
  /// The period that makes the scheduler answer so.
  const fn period(self) -> Duration {
    match self {
      | Self::Accepted => PERIOD,
      | Self::InvalidPeriod => Duration::ZERO,
      | Self::DelayTooLong => TOO_LONG,
    }
  }
}

impl From<&ScheduleError> for Answer {
  fn from(refusal: &ScheduleError) -> Self {
    match refusal {
      | ScheduleError::InvalidPeriod(_) => Self::InvalidPeriod,
      | ScheduleError::DelayTooLong(_) => Self::DelayTooLong,
      | ScheduleError::SchedulerShutDown(_) => panic!("the system still runs"),
      | ScheduleError::TaskRefused(_) | ScheduleError::TaskKeptWithoutThread(_) => {
        panic!("the dispatcher takes every task: {refusal}")
      },
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Start {
  key: Key,
  mode: Mode,
  answer: Answer,
  passes_on: bool,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Supervisor {
  Resumes,
  Restarts,
}

#[derive(Clone, Copy, Debug)]
enum Command {
  /// Starts a timer that sends `Due` with this number.
  Start(Start, u32),
  Due(u32),
  /// Notes which timers are active.
  Look,
}

#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
enum SpecTimer {
  Idle,
  Running {},
}

/// The state of the spec that shows in the system.
#[derive(Deserialize)]
struct SpecState {
  first: SpecTimer,
  second: SpecTimer,
  returned: Answer,
  cause: Answer,
  restarts: u32,
  heard: BTreeSet<u32>,
}

impl From<SpecState> for Observed {
  fn from(spec: SpecState) -> Self {
    let is_active = |timer: &SpecTimer| matches!(timer, SpecTimer::Running {});
    Self {
      first: is_active(&spec.first),
      second: is_active(&spec.second),
      returned: spec.returned,
      cause: spec.cause,
      restarts: spec.restarts,
      heard: spec.heard,
    }
  }
}

/// What the replay sees of the system: which timers are active, what the last step returned to the
/// actor and told its supervisor, and which messages the timers sent in it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "SpecState")]
struct Observed {
  first: bool,
  second: bool,
  returned: Answer,
  cause: Answer,
  restarts: u32,
  heard: BTreeSet<u32>,
}

#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Observed>>);

impl Shared {
  fn with<R>(&self, change: impl FnOnce(&mut Observed) -> R) -> R {
    change(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
  }

  fn returned(&self, outcome: &StdResult<(), ScheduleError>) {
    self.with(|seen| seen.returned = outcome.as_ref().err().map_or(Answer::Accepted, Answer::from));
  }

  /// Notes a refusal that reached the supervisor.
  fn passed_on(&self, refusal: &ScheduleError) {
    let before = self.with(|seen| mem::replace(&mut seen.cause, refusal.into()));
    assert_eq!(before, Answer::Accepted, "a start fails its actor once");
  }

  fn active(&self, active: [bool; 2]) {
    self.with(|seen| [seen.first, seen.second] = active);
  }
}

struct ClassicTimers(Shared);

impl Actor for ClassicTimers {
  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> StdResult<(), ActorError> {
    self.0.with(|seen| seen.restarts += 1);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    let timers = context.timers();
    match message.downcast_ref::<Command>().expect("the actor only gets commands") {
      | Command::Start(start, number) => {
        let (key, due, period) = (start.key.name(), Message::new(Command::Due(*number)), start.answer.period());
        let outcome = match start.mode {
          | Mode::Single => timers.start_single_timer(key, due, period),
          | Mode::FixedDelay => timers.start_timer_with_fixed_delay(key, due, period),
          | Mode::FixedDelayWithInitial => timers.start_timer_with_fixed_delay_with_initial(key, due, PERIOD, period),
          | Mode::FixedRate => timers.start_timer_at_fixed_rate(key, due, period),
          | Mode::FixedRateWithInitial => timers.start_timer_at_fixed_rate_with_initial(key, due, PERIOD, period),
        };
        self.0.returned(&outcome);
        if start.passes_on {
          outcome?;
        }
      },
      | Command::Due(number) => self.0.with(|seen| seen.heard.extend([*number])),
      | Command::Look => self.0.active(KEYS.map(|key| timers.is_timer_active(key))),
    }
    Ok(())
  }
}

struct ClassicSupervisor {
  supervisor: Supervisor,
  seen: Shared,
}

impl Actor for ClassicSupervisor {
  fn supervisor_strategy(&self) -> ClassicStrategy {
    let (seen, supervisor) = (self.seen.clone(), self.supervisor);
    ClassicStrategy::one_for_one(1000).with_logging_enabled(false).with_decider(
      move |_: &ClassicActorRef, failure: &FailureCause| {
        let heard = failure.with_ref(|refusal: &ScheduleError| seen.passed_on(refusal)).ok().flatten();
        assert!(heard.is_some(), "the actor failed with {failure:?}");
        match supervisor {
          | Supervisor::Resumes => Directive::Resume,
          | Supervisor::Restarts => Directive::Restart,
        }
      },
    )
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> StdResult<(), ActorError> {
    let seen = self.seen.clone();
    context.actor_of(ClassicProps::new(move || ClassicTimers(seen.clone())), "timers")?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    context.child("timers").expect("the actor lives").tell(message, context.self_ref());
    Ok(())
  }
}

fn typed_timers(seen: Shared) -> Behavior<Command> {
  Behaviors::with_timers(move |timers: TimerScheduler<Command>| {
    let seen = seen.clone();
    seen.with(|seen| seen.restarts += 1);
    Behaviors::try_receive_message(move |command: Command| {
      match command {
        | Command::Start(start, number) => {
          let (key, due, period) = (start.key.name(), Command::Due(number), start.answer.period());
          let outcome = match start.mode {
            | Mode::Single => timers.start_single_timer(key, due, period),
            | Mode::FixedDelay => timers.start_timer_with_fixed_delay(key, due, period),
            | Mode::FixedDelayWithInitial => timers.start_timer_with_fixed_delay_with_initial(key, due, PERIOD, period),
            | Mode::FixedRate => timers.start_timer_at_fixed_rate(key, due, period),
            | Mode::FixedRateWithInitial => timers.start_timer_at_fixed_rate_with_initial(key, due, PERIOD, period),
          };
          seen.returned(&outcome);
          if start.passes_on {
            outcome?;
          }
        },
        | Command::Due(number) => seen.with(|seen| seen.heard.extend([number])),
        | Command::Look => seen.active(KEYS.map(|key| timers.is_timer_active(key))),
      }
      Ok(Behaviors::same())
    })
  })
}

#[derive(Default)]
struct HandClock(AtomicU64);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Relaxed))
  }
}

/// The two actors that own timers.
#[derive(Clone, Copy, Debug)]
enum Kind {
  Classic,
  Typed,
}

enum Subject {
  Classic(ClassicActorRef),
  Typed(ActorRef<Command>),
}

struct Running {
  kit: ActorTestKit,
  clock: Arc<HandClock>,
  subject: Subject,
}

impl Running {
  fn new(kind: Kind, supervisor: Supervisor, seen: &Shared) -> Self {
    let clock = Arc::new(HandClock::default());
    // The failures of a replay are many. The event stream still has them.
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(clock.clone()))
      .with_setup(LoggersSetup::defaults().with_loggers(Vec::new()))
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off));
    let kit = ActorTestKit::with_setup("TimerStartRefusalMbt", setup);
    let subject = match kind {
      | Kind::Classic => {
        let seen = seen.clone();
        let props = ClassicProps::new(move || ClassicSupervisor { supervisor, seen: seen.clone() });
        let system = kit.system().classic().downgrade();
        Subject::Classic(system.system_actor_of(props, "supervisor").expect("the actor starts"))
      },
      | Kind::Typed => {
        Self::hear_the_supervisor(&kit, seen);
        let strategy = match supervisor {
          | Supervisor::Resumes => SupervisorStrategy::resume(),
          | Supervisor::Restarts => SupervisorStrategy::restart().into(),
        };
        let behavior = Behaviors::supervise(typed_timers(seen.clone())).on_failure::<ScheduleError>(strategy);
        Subject::Typed(kit.spawn(behavior))
      },
    };
    let running = Self { kit, clock, subject };
    running.run_until_idle();
    // The first instance of the typed behavior is no restart.
    seen.with(|seen| seen.restarts = 0);
    running
  }

  /// A typed supervisor logs the failure that it handles, with the failure as the cause.
  fn hear_the_supervisor(kit: &ActorTestKit, seen: &Shared) {
    let (classic, seen) = (kit.system().classic(), seen.clone());
    let listener =
      classic.downgrade().function_ref("failures", move |_: Option<&ClassicActorRef>, message: Message| {
        let error = message.downcast_ref::<LoggedError>().expect("the listener only gets errors");
        let heard = error.with_cause_ref(|refusal: &ScheduleError| seen.passed_on(refusal)).ok().flatten();
        assert!(heard.is_some(), "the system logged {:?}", error.cause_message());
      });
    assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<LoggedError>()));
  }

  fn send(&self, command: Command) {
    match &self.subject {
      | Subject::Classic(actor) => actor.tell(Message::new(command), actor.no_sender()),
      | Subject::Typed(actor) => actor.tell(command),
    }
    self.run_until_idle();
  }

  fn elapse(&self) {
    let system = self.kit.system().classic();
    for _ in 0..TICKS_OF_AN_ELAPSE {
      self.clock.0.fetch_add(u64::try_from(TICK.as_nanos()).expect("a tick is short"), Ordering::Relaxed);
      while let TickOutcome::Advanced = system.advance_scheduler_tick() {}
      self.run_until_idle();
    }
  }

  fn run_until_idle(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }
}

struct Timers {
  kind: Kind,
  running: Option<Running>,
  seen: Shared,
  /// The number of the next step, which names the message of the timer that it starts.
  number: u32,
}

impl Timers {
  const fn running(&self) -> &Running {
    self.running.as_ref().expect("a walk spawns the actor first")
  }

  /// Takes one step, and looks at the timers after it.
  fn take(&mut self, step: impl FnOnce(&Running)) {
    self.seen.with(|seen| {
      seen.returned = Answer::Accepted;
      seen.cause = Answer::Accepted;
      seen.heard.clear();
    });
    step(self.running());
    self.running().send(Command::Look);
    self.number += 1;
  }

  fn begin(&mut self) {
    self.running = None;
    self.seen = Shared::default();
    self.number = 0;
  }
}

/// The value a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for Timers {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.begin(),
      | "spawn" => {
        self.running = Some(Running::new(self.kind, pick(step, "supervisor")?, &self.seen));
        self.number = 1;
      },
      | "elapse" => self.take(Running::elapse),
      | "rest" => {},
      | action if ["accept", "refuse"].contains(&action) || action.starts_with("mutant") => {
        let start = Command::Start(pick(step, "start")?, self.number);
        self.take(|running| running.send(start));
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Timers {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Timers> for Observed {
  fn from_driver(driver: &Timers) -> Result<Self> {
    Ok(driver.seen.with(|seen| seen.clone()))
  }
}

/// Replays walks that take the steps of the action `step`.
fn replay(kind: Kind, step: &str, mode: ReplayMode) -> Walks {
  let (recorder, walks) = Recorder::over(Timers { kind, running: None, seen: Shared::default(), number: 0 });
  let config = Config {
    test_name: format!("timer_start_refusal {kind:?} {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("timer_start_refusal_contract".to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: SEED.to_owned(),
    },
  };
  walks.finish(if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  })
}

fn assert_matches_the_model(kind: Kind, mode: ReplayMode) {
  let walks = replay(kind, "step", mode);
  assert!(walks.divergences.is_empty(), "the timers diverge at {:?}", walks.divergences);
  let expected = ["accept", "elapse", "init", "refuse", "rest", "spawn"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken action parts from the timers at its own step, and only in what it breaks.
fn assert_rejects_each_mutant(kind: Kind, mode: ReplayMode) {
  for (name, fields) in [
    ("OldTimerStays", &["first", "second"][..]),
    ("NewTimerIsAdded", &["first", "second"]),
    ("OtherTimerIsCancelled", &["first", "second"]),
    ("RefusalIsHidden", &["returned"]),
    ("SupervisorHearsNothing", &["cause"]),
  ] {
    let action = format!("mutant{name}");
    let expected: BTreeSet<Divergence> =
      fields.iter().map(|field| (action.clone(), vec![(*field).to_owned()])).collect();
    let found = replay(kind, &format!("mutantStep{name}"), mode).divergences;
    assert_eq!(found, expected, "`{action}` diverges only in what it breaks");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_timer_start_refusal_matches_quint_spec() {
  assert_matches_the_model(Kind::Classic, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_timer_start_refusal_rejects_each_mutant() {
  assert_rejects_each_mutant(Kind::Classic, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_timer_start_refusal_matches_quint_spec() {
  assert_matches_the_model(Kind::Typed, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_timer_start_refusal_rejects_each_mutant() {
  assert_rejects_each_mutant(Kind::Typed, mode_of_the_run());
}

#[test]
fn timer_start_refusal_matches_cached_walks() {
  for kind in [Kind::Classic, Kind::Typed] {
    assert_matches_the_model(kind, ReplayMode::Cache);
  }
}

#[test]
fn timer_start_refusal_rejects_each_cached_mutant() {
  for kind in [Kind::Classic, Kind::Typed] {
    assert_rejects_each_mutant(kind, ReplayMode::Cache);
  }
}
