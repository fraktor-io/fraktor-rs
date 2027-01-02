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

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use anyhow::{anyhow, ensure, Result};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal},
};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_testkit::{dilated, fault::WakeGate, memory::InMemoryJournal};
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
const PATIENCE: Duration = Duration::from_secs(10);
/// The runs that end with a stop, with the number of their states.
const RUNS: [(&str, usize); 3] =
  [("stopDuringWriteTest", 13), ("stopDuringRecoveryTest", 6), ("stopWhileReadyTest", 4)];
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

/// Which host a run plays on.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Host {
  Real,
  /// After the first write that completes with a stop pending, the actor ends.
  StopsEarly,
}

fn aggregate(to: ActorRef<Seen>) -> Behavior<u64> {
  let signals = to.clone();
  EventSourcedBehavior::new(
    "stops",
    0,
    move |_, command: &u64| {
      let reply = Seen::Reply(*command);
      Effect::persist(command.to_string()).then_reply(to.clone(), move |_| reply)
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
  kit: ActorTestKit,
  probe: TestProbe<()>,
  actor: ActorRef<u64>,
  seen: Arc<Mutex<Vec<Seen>>>,
  recovery: WakeGate,
  writes: Vec<WakeGate>,
  completed: usize,
  sent: u64,
  /// The commands that were sent before the stop.
  admitted: Vec<u64>,
  stop_requested: bool,
}

impl Running {
  fn start() -> Self {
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
    let kit = ActorTestKit::with_setup("PersistenceEffectorHost", ActorSystemSetup::empty().with_setup(persistence));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    let to = kit.spawn(Behaviors::receive_message(move |event| {
      log.lock().expect("the log").push(event);
      Behaviors::same()
    }));
    let (probe, actor) = (kit.create_test_probe(), kit.spawn(aggregate(to)));
    let running = Self {
      kit,
      probe,
      actor,
      seen,
      recovery,
      writes,
      completed: 0,
      sent: 0,
      admitted: Vec::new(),
      stop_requested: false,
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

  fn is_writing(&self) -> bool {
    self.writes[self.completed].is_parked()
  }

  /// Waits until only the test can move the actor on: the journal holds its work, or it has ended, or it
  /// has nothing left to do.
  fn settle(&self) {
    self.probe.await_assert_within(dilated(PATIENCE), || {
      let replied = self.replies().len();
      let idle =
        replied == self.admitted.len() && !self.stop_requested && self.seen.lock().unwrap().contains(&Seen::Recovered);
      let rests = self.recovery.is_parked() || (replied == self.completed && (self.is_writing() || idle));
      assert!(self.has_ended() || rests, "the actor still works: {:?}", self.seen);
    });
  }

  fn send(&mut self) {
    self.sent += 1;
    if !self.stop_requested {
      self.admitted.push(self.sent);
    }
    self.actor.tell(self.sent);
  }

  fn take(&mut self, event: Event, host: Host) -> Result<()> {
    match event {
      | Event::RecoveryCompleted => self.recovery.release(),
      | Event::PersistStarted => ensure!(self.is_writing(), "the journal has no write: {:?}", self.seen),
      | Event::PersistCompleted => {
        self.writes[self.completed].release();
        self.completed += 1;
        if host == Host::StopsEarly && self.stop_requested {
          self.settle();
          self.kit.stop(&self.actor);
        }
      },
      | Event::StopRequested => {
        self.stop_requested = true;
        self.actor.clone().unsafe_upcast::<PoisonPill>().tell(PoisonPill);
      },
      | Event::Terminated => self.probe.expect_terminated_within(&self.actor, dilated(PATIENCE)),
      | Event::CommandHandled => return Err(anyhow!("every command of this aggregate writes")),
    }
    Ok(())
  }
}

struct HostDriver {
  host: Host,
  running: Running,
  log: Log<View>,
}

impl HostDriver {
  fn new(host: Host, log: Log<View>) -> Self {
    Self { host, running: Running::start(), log }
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
        self.running.take(Event::deserialize(event.clone())?, self.host)?;
      },
      | other => return Err(anyhow!("unknown action `{other}`")),
    }
    self.running.settle();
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
    Ok(View { replied: replies.len() as u64, ended })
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

fn replay_run(run: &str, host: Host, log: &Log<View>) -> Result<()> {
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
  let driver = HostDriver::new(host, log.clone());
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn a_stop_waits_for_the_write_and_every_stashed_command() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Host::Real, &log).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
}

/// The model stops with a command in the stash, and the actor writes that command instead.
#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_model_that_stops_before_the_stash_diverges() {
  for run in ["mutantStopSkipsTheStashTest", "mutantStopDropsTheStashTest"] {
    let log = Log::default();
    let answer = answer_at(replay_run(run, Host::Real, &log), &log, 7, "TakeEvent");
    assert_eq!(answer, View { replied: 1, ended: false }, "{run}");
  }
}

/// The actor stops with a command in the stash, and the contract rejects it at the completed write.
#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_host_that_stops_before_the_stash_diverges() {
  let log = Log::default();
  let answer = answer_at(replay_run("stopDuringWriteTest", Host::StopsEarly, &log), &log, 7, "TakeEvent");
  assert_eq!(answer, View { replied: 1, ended: true });
}
