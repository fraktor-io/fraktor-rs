// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The stop runs of `persistence_effector_contract.qnt` on a running event sourced actor.
//!
//! The journal holds the recovery and each write until the run completes them, so the stop arrives during
//! the write and with a command in the stash, as in `EventSourcedBehaviorStashSpec.scala:779-789`.
//!
//! An actor whose commands write nothing handles its whole stash in one turn, so nobody can look at it
//! between two commands. The replay then takes what the actor did one command at a time.
//!
//! Each run plays twice: with the actors on the thread of the test, and with the actors on the worker
//! threads of their dispatcher, where nobody but the dispatcher starts the work of a journal reply.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use anyhow::{anyhow, ensure, Result};
use fraktor_actor::adaptor::StdRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal},
};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_testkit::{fault::WakeGate, memory::InMemoryJournal};
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, State, Step,
};
use serde::Deserialize;

use crate::divergence::{answer_at, Log};

const SPEC: &str = "../../crates/persistence/domain/specs/interface/persistence_effector_contract.qnt";
const SEED: &str = "0x2879";
/// The probe applies the time factor to it.
const PATIENCE: Duration = Duration::from_secs(10);
/// The runs that end with a stop, with the number of their states.
const RUNS: [(&str, Commands, usize); 4] = [
  ("stopDuringWriteTest", Commands::Write, 13),
  ("stopDuringRecoveryTest", Commands::Write, 6),
  ("stopAfterReadOnlyCommandsTest", Commands::ReadOnly, 9),
  ("stopWhileReadyTest", Commands::Write, 4),
];
/// More writes than any run has.
const WRITES: usize = 4;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Recovering,
  Ready,
  Persisting,
  Draining,
  Stopping,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Event {
  RecoveryCompleted,
  PersistStarted,
  PersistCompleted,
  CommandHandled,
  StopRequested,
  Terminated,
}

#[derive(Deserialize)]
struct ModelState {
  phase: Phase,
  replied: u64,
}

/// What the outside sees of the actor: its replies, and whether it has ended.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(from = "ModelState")]
struct View {
  replied: u64,
  ended: bool,
}

impl From<ModelState> for View {
  fn from(state: ModelState) -> Self {
    Self { replied: state.replied, ended: matches!(state.phase, Phase::Stopping | Phase::Stopped) }
  }
}

/// What the actor tells the test, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
  Recovered,
  Reply(u64),
  PostStop,
}

/// What the commands of a run do before the actor replies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commands {
  Write,
  ReadOnly,
}

#[derive(Clone, Copy, Debug)]
enum Command {
  Write(u64),
  Read(u64),
}

/// Which host a run plays on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Host {
  Real,
  /// After the first command that it completes with a stop pending, the actor ends.
  StopsEarly,
}

/// Which threads run the actors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Threads {
  /// The thread of the test, which delivers the messages while it waits.
  Test,
  /// The worker threads of the default dispatcher. The test only waits.
  Workers,
}

/// How a run plays.
#[derive(Clone, Copy, Debug)]
struct Stage {
  commands: Commands,
  host: Host,
  threads: Threads,
}

fn aggregate(to: ActorRef<Seen>, host: Host) -> Behavior<Command> {
  let signals = to.clone();
  EventSourcedBehavior::new(
    "stops",
    0,
    move |_, command: &Command| -> Effect<String, u64> {
      match *command {
        | Command::Write(id) => Effect::persist(id.to_string()).then_reply(to.clone(), move |_| Seen::Reply(id)).into(),
        // `then_stop` leaves the commands in the stash unhandled.
        | Command::Read(id) if host == Host::StopsEarly => {
          Effect::reply(to.clone(), Seen::Reply(id)).then_stop().into()
        },
        | Command::Read(id) => Effect::reply(to.clone(), Seen::Reply(id)).into(),
      }
    },
    |handled: u64, _: &String| handled + 1,
  )
  .receive_signal(move |_, signal, _| {
    signals.tell(match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => Seen::Recovered,
      | EffectorSignal::Actor(Signal::PostStop) => Seen::PostStop,
      | _ => return Ok(false),
    });
    Ok(true)
  })
  .into_behavior()
}

struct Running {
  stage: Stage,
  kit: ActorTestKit,
  probe: TestProbe<()>,
  actor: ActorRef<Command>,
  seen: Arc<Mutex<Vec<Seen>>>,
  recovery: WakeGate,
  writes: Vec<WakeGate>,
  completed: usize,
  /// The commands that the run has completed without a write.
  handled: usize,
  sent: u64,
  /// The commands that were sent before the stop.
  admitted: Vec<u64>,
  stop_requested: bool,
  ran_on_the_test_thread: Arc<AtomicBool>,
}

impl Running {
  fn start(stage: Stage) -> Self {
    let (journal, recovery) = (InMemoryJournal::new(), WakeGate::new());
    let writes: Vec<_> = (0..WRITES).map(|_| WakeGate::new()).collect();
    for gate in [&recovery].into_iter().chain(&writes) {
      journal.arm_gate(gate.clone());
    }
    let plugin = PluginSettings::new(move |_, _| {
      let journal = journal.clone();
      Ok(AsyncWriteJournal::props(move || journal.clone()))
    });
    let persistence = PersistenceSetup::new().with_plugin("held", plugin).with_default_journal("held");
    let setup = ActorSystemSetup::empty().with_setup(persistence);
    let setup = match stage.threads {
      | Threads::Test => setup,
      | Threads::Workers => setup.with_setup(StdRuntimeSetup),
    };
    let kit = ActorTestKit::with_setup("PersistenceEffectorHost", setup);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let ran_on_the_test_thread = Arc::new(AtomicBool::new(false));
    let (log, ran_here, test) = (Arc::clone(&seen), Arc::clone(&ran_on_the_test_thread), thread::current().id());
    let to = kit.spawn(Behaviors::receive_message(move |event| {
      ran_here.fetch_or(thread::current().id() == test, Ordering::Relaxed);
      log.lock().expect("the log").push(event);
      Behaviors::same()
    }));
    let (probe, actor) = (kit.create_test_probe(), kit.spawn(aggregate(to, stage.host)));
    let running = Self {
      stage,
      kit,
      probe,
      actor,
      seen,
      recovery,
      writes,
      completed: 0,
      handled: 0,
      sent: 0,
      admitted: Vec::new(),
      stop_requested: false,
      ran_on_the_test_thread,
    };
    running.settle();
    running
  }

  fn replies(&self) -> Vec<u64> {
    let seen = self.seen.lock().expect("the log");
    seen.iter().filter_map(|event| if let Seen::Reply(id) = event { Some(*id) } else { None }).collect()
  }

  fn has_ended(&self) -> bool {
    self.seen.lock().expect("the log").contains(&Seen::PostStop)
  }

  /// The replies that the run has reached. Without writes the actor may be ahead of the run.
  fn reached(&self, replies: usize) -> usize {
    match self.stage.commands {
      | Commands::Write => replies,
      | Commands::ReadOnly => replies.min(self.handled),
    }
  }

  fn is_writing(&self) -> bool {
    self.writes[self.completed].is_parked()
  }

  /// Waits until only the test can move the actor on: the journal holds its work, or it has ended, or it
  /// has nothing left to do.
  fn settle(&self) {
    self.probe.await_assert_within(PATIENCE, || {
      let replied = self.replies().len();
      let idle =
        replied == self.admitted.len() && !self.stop_requested && self.seen.lock().unwrap().contains(&Seen::Recovered);
      let rests = self.recovery.is_parked() || (replied == self.completed && self.is_writing()) || idle;
      assert!(self.has_ended() || rests, "the actor still works: {:?}", self.seen);
    });
  }

  fn send(&mut self) {
    self.sent += 1;
    if !self.stop_requested {
      self.admitted.push(self.sent);
    }
    self.actor.tell(match self.stage.commands {
      | Commands::Write => Command::Write(self.sent),
      | Commands::ReadOnly => Command::Read(self.sent),
    });
  }

  fn take(&mut self, event: Event) -> Result<()> {
    match event {
      | Event::RecoveryCompleted => self.recovery.release(),
      | Event::PersistStarted => ensure!(self.is_writing(), "the journal has no write: {:?}", self.seen),
      | Event::PersistCompleted => {
        self.writes[self.completed].release();
        self.completed += 1;
        if self.stage.host == Host::StopsEarly && self.stop_requested {
          self.settle();
          self.kit.stop(&self.actor);
          self.probe.await_assert_within(PATIENCE, || assert!(self.has_ended(), "no end: {:?}", self.seen));
        }
      },
      | Event::StopRequested => {
        self.stop_requested = true;
        self.actor.clone().unsafe_upcast::<PoisonPill>().tell(PoisonPill);
      },
      | Event::Terminated => self.probe.expect_terminated_within(&self.actor, PATIENCE),
      | Event::CommandHandled => {
        ensure!(self.stage.commands == Commands::ReadOnly, "the commands of this run write");
        self.handled += 1;
      },
    }
    Ok(())
  }
}

/// A replay that diverges ends with a write in the journal. The system ends without delay once the
/// journal lets it go.
impl Drop for Running {
  fn drop(&mut self) {
    for gate in [&self.recovery].into_iter().chain(&self.writes) {
      gate.release();
    }
  }
}

struct HostDriver {
  running: Running,
  log: Log<View>,
}

impl HostDriver {
  fn new(stage: Stage, log: Log<View>) -> Self {
    Self { running: Running::start(stage), log }
  }
}

impl ReplayDriver for HostDriver {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    match step.action_taken() {
      | "Init" => {},
      | "TakeCommand" => self.running.send(),
      // The actor takes the command out of its stash by itself, and the next write shows it.
      | "Unstash" => {},
      | "TakeEvent" => {
        let event = step.nondet_pick("event").ok_or_else(|| anyhow!("no event"))?;
        self.running.take(Event::deserialize(event.clone())?)?;
      },
      | other => return Err(anyhow!("unknown action `{other}`")),
    }
    self.running.settle();
    ensure!(
      self.running.stage.threads == Threads::Test || !self.running.ran_on_the_test_thread.load(Ordering::Relaxed),
      "the test thread ran an actor"
    );
    let view = self.observe_state()?;
    self.log.borrow_mut().push((step.action_taken().to_owned(), view));
    Ok(())
  }

  fn observe_state(&self) -> Result<View> {
    let (replies, admitted) = (self.running.replies(), &self.running.admitted);
    ensure!(admitted.starts_with(&replies), "the replies {replies:?} are not the first of {admitted:?}");
    let seen = self.running.seen.lock().expect("the log");
    let ended = seen.contains(&Seen::PostStop);
    ensure!(!ended || seen.last() == Some(&Seen::PostStop), "a stopped actor replied: {seen:?}");
    let reached = self.running.reached(replies.len());
    Ok(View { replied: reached as u64, ended: ended && reached == replies.len() })
  }
}

impl State<HostDriver> for View {
  fn from_driver(driver: &HostDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for HostDriver {
  type State = View;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

fn replay_run(run: &str, stage: Stage, log: &Log<View>) -> Result<()> {
  let config = TestRunner {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  let driver = HostDriver::new(stage, log.clone());
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
}

fn replay_the_stop_runs(threads: Threads) {
  for (run, commands, states) in RUNS {
    let log = Log::default();
    replay_run(run, Stage { commands, host: Host::Real, threads }, &log).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn a_stop_waits_for_the_write_and_every_stashed_command() {
  replay_the_stop_runs(Threads::Test);
}

/// The mailbox of the actor runs after a journal reply only when the reply schedules it.
#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn a_stop_waits_for_the_write_and_every_stashed_command_on_worker_threads() {
  replay_the_stop_runs(Threads::Workers);
}

/// The model stops with a command in the stash, and the actor handles that command instead.
#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_model_that_stops_before_the_stash_diverges() {
  for (run, commands, before) in [
    ("mutantStopSkipsTheStashTest", Commands::Write, 7),
    ("mutantStopDropsTheStashTest", Commands::Write, 7),
    ("mutantHandledCommandSkipsTheStashTest", Commands::ReadOnly, 6),
  ] {
    for threads in [Threads::Test, Threads::Workers] {
      let (log, stage) = (Log::default(), Stage { commands, host: Host::Real, threads });
      let answer = answer_at(replay_run(run, stage, &log), &log, before, "TakeEvent");
      assert_eq!(answer, View { replied: 1, ended: false }, "{run} on {threads:?}");
    }
  }
}

/// The actor stops with a command in the stash, and the contract rejects it at the command before.
#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_host_that_stops_before_the_stash_diverges() {
  for (run, commands, before) in
    [("stopDuringWriteTest", Commands::Write, 7), ("stopAfterReadOnlyCommandsTest", Commands::ReadOnly, 6)]
  {
    for threads in [Threads::Test, Threads::Workers] {
      let (log, stage) = (Log::default(), Stage { commands, host: Host::StopsEarly, threads });
      let answer = answer_at(replay_run(run, stage, &log), &log, before, "TakeEvent");
      assert_eq!(answer, View { replied: 1, ended: true }, "{run} on {threads:?}");
    }
  }
}
