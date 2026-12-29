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

//! Replays `specs/impl/timer_floor_impl.qnt` of the actor kernel with
//! `quint-connect` on a real system whose clock the test moves (#2322, #2980).
//!
//! Each actor of the model is an actor with a receive timeout. `look` runs the
//! system until idle. `reserve` and `turnOff` do the same, and then let the actor
//! handle a message that sets or clears its timeout. A look that the floor skips
//! though a timeout is due shows as a timeout that has not been delivered, so
//! every step compares the clock and the timeouts that each actor has received.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fmt, io, mem,
  rc::Rc,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestConfig, RunConfig},
  Config, Driver, Result as ReplayResult, State, Step,
};
use serde::{Deserialize, Deserializer};

use crate::tests::pick;

const SPEC: &str = "../../actor/kernel/specs/impl/timer_floor_impl.qnt";
const SEED: &str = "0x2322";
const SAMPLES: usize = 40;
const STEPS: usize = 15;
const TICK: Duration = Duration::from_millis(10);

struct TickClock(AtomicU64);

impl Clock for TickClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// Sets its receive timeout as told, and turns it off once it has come.
struct Waiter {
  delivered: Arc<AtomicU64>,
}

impl Actor for Waiter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&setting) = message.downcast_ref::<ReceiveTimeoutSetting>() {
      context.set_receive_timeout(setting);
    } else if message.is::<ReceiveTimeout>() {
      self.delivered.fetch_add(1, Ordering::SeqCst);
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    }
    Ok(())
  }
}

/// What a user sees: the clock in ticks, and the timeouts of each actor.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  now: u64,
  delivered: BTreeMap<usize, u64>,
}

struct World {
  system: ActorSystem,
  clock: Arc<TickClock>,
  waiters: [(ActorRef, Arc<AtomicU64>); 2],
}

impl World {
  fn new() -> Self {
    let clock = Arc::new(TickClock(AtomicU64::new(0)));
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("TimerFloorMbt", Arc::new(ChannelBoundary::new()), setup);
    let waiters = [(); 2].map(|()| {
      let delivered = Arc::new(AtomicU64::new(0));
      let counter = Arc::clone(&delivered);
      (system.actor_of(Props::new(move || Waiter { delivered: Arc::clone(&counter) })), delivered)
    });
    system.run_until_idle();
    Self { system, clock, waiters }
  }

  /// Delivers what is due, and then lets the actor handle `setting`.
  fn set(&mut self, actor: usize, setting: ReceiveTimeoutSetting) {
    self.system.run_until_idle();
    self.waiters[actor].0.tell(setting, self.system.dead_letters());
    self.system.run_until_idle();
  }

  fn apply(&mut self, action: &str, step: &dyn StepView) -> ReplayResult {
    match action {
      | "reserve" | "mutantReserveKeepsFloor" | "mutantReserveRaisesFloor" => {
        let delay = TICK * pick::<u32>(step, "delay")?;
        self.set(pick(step, "actor")?, ReceiveTimeoutSetting::Finite(delay));
      },
      | "turnOff" => self.set(pick(step, "actor")?, ReceiveTimeoutSetting::Undefined),
      | "look" | "mutantLookClearsFloor" => self.system.run_until_idle(),
      | "advance" => {
        let by = TICK * pick::<u32>(step, "by")?;
        self.clock.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn seen(&self) -> Seen {
    Seen {
      now: (self.clock.monotonic().as_nanos() / TICK.as_nanos()) as u64,
      delivered: self.waiters.iter().map(|(_, delivered)| delivered.load(Ordering::SeqCst)).enumerate().collect(),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first state of a walk in which the model and the system differ.
#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  model: Seen,
  system: Seen,
}

/// The walks of one replay, each compared with a system of its own up to its
/// first divergence.
#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  step: usize,
  action: String,
  compared: BTreeSet<String>,
  /// The most timeouts that one walk delivered.
  delivered: u64,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_owned();
    if self.action == "start" {
      self.started += 1;
      self.step = 0;
      self.current = Some(World::new());
      return Ok(());
    }
    self.step += 1;
    self.current.as_mut().map_or(Ok(()), |world| world.apply(&self.action, step))
  }

  fn compare(&mut self, model: &Seen) {
    let Some(system) = self.current.as_ref().map(World::seen) else { return };
    self.compared.insert(self.action.clone());
    self.delivered = self.delivered.max(system.delivered.values().sum());
    if system != *model {
      self.current = None;
      let action = mem::take(&mut self.action);
      self.divergences.push(Divergence { step: self.step, action, model: model.clone(), system });
    }
  }
}

struct FloorDriver(Rc<RefCell<Walks>>);

/// The model's state, or the walks that compare themselves with it.
#[derive(Debug)]
enum Compared {
  Model(Seen),
  Walks(WalksHandle),
}

struct WalksHandle(Rc<RefCell<Walks>>);

impl fmt::Debug for WalksHandle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.0.borrow().divergences.fmt(f)
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Seen,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.0.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

impl State<FloorDriver> for Compared {
  fn from_driver(driver: &FloorDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for FloorDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FloorDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = TestConfig {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some("timer_floor_impl".to_owned()),
      init: Some("start".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = FloorDriver(Rc::clone(&walks));
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn timer_floor_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the system left the model: {:#?}", walks.divergences);
  assert_eq!(walks.compared.into_iter().collect::<Vec<_>>(), ["advance", "look", "reserve", "start", "turnOff"]);
  assert!(walks.delivered > 1, "a walk delivers more than one timeout");
}

/// Each broken floor hides a due timeout: a walk first leaves the system at a
/// step that looks, where the system has delivered a timeout that the model has
/// not.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn timer_floor_rejects_each_mutant() {
  let mut found = Vec::new();
  for (walk, step, action) in [
    ("mutantStepReserveKeepsFloor", 4, "look"),
    ("mutantStepReserveRaisesFloor", 11, "mutantReserveRaisesFloor"),
    ("mutantStepLookClearsFloor", 11, "mutantLookClearsFloor"),
  ] {
    let walks = replay(walk);
    for Divergence { step, action, model, system } in &walks.divergences {
      assert_ne!(action, "advance", "{walk}, step {step}: only a look delivers");
      assert_eq!(model.now, system.now, "{walk}, step {step} ({action}): `now` agrees");
      let hidden = model.delivered.iter().all(|(actor, count)| *count <= system.delivered[actor]);
      assert!(hidden, "{walk}, step {step} ({action}): `delivered` of {model:?} falls behind {system:?}");
    }
    let earliest = walks.divergences.into_iter().map(|it| (it.step, it.action)).min();
    found.push((walk, earliest, Some((step, action.to_owned()))));
  }
  for (walk, earliest, expected) in &found {
    assert_eq!(earliest, expected, "{walk}: where `delivered` first differs; all: {found:?}");
  }
}
