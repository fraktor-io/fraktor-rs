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

//! Replays `../kernel/specs/boundary/system_driver_lifetime_boundary.qnt` against
//! real `EmbassyPump` and `WasmPump` drivers backed by test hosts.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::Poll;
use std::time::Duration;

use fraktor_actor as _;
use fraktor_actor_adaptor_embassy::{EmbassyHost, EmbassyPump, EmbassyRuntimeSetup};
use fraktor_actor_adaptor_wasm::{Host as WasmHost, WasmPump, WasmRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFuture;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::system_driver::DriveEnd;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/boundary/system_driver_lifetime_boundary.qnt";
const MAIN: &str = "system_driver_lifetime_boundary";
const SEED: &str = "0x3605";
const WALKS: (usize, usize) = (250, 6);
const MUTANT_WALKS: (usize, usize) = (120, 6);
const MAX_PUMP_TURNS: usize = 256;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum PumpKind {
  Embassy,
  Wasm,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
#[expect(clippy::enum_variant_names, reason = "matches the Quint sum type variants")]
enum DriverEnd {
  DrivePending,
  DriveTerminated,
  DriveReleased,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  returned: bool,
  kept: bool,
  completed: bool,
  released: bool,
  driver_woken: bool,
  driver_end: DriverEnd,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("returned", self.returned.to_string()),
      ("kept", self.kept.to_string()),
      ("completed", self.completed.to_string()),
      ("released", self.released.to_string()),
      ("driverWoken", self.driver_woken.to_string()),
      ("driverEnd", format!("{:?}", self.driver_end)),
    ]
  }
}

#[derive(Default)]
struct TestHost {
  now_nanos: AtomicU64,
  pump_requested: AtomicBool,
}

impl TestHost {
  fn pump_requested(&self) -> bool {
    self.pump_requested.load(Ordering::Acquire)
  }

  fn take_pump_requested(&self) -> bool {
    self.pump_requested.swap(false, Ordering::AcqRel)
  }
}

impl EmbassyHost for TestHost {
  fn now(&self) -> Duration {
    Duration::from_nanos(self.now_nanos.load(Ordering::Relaxed))
  }

  fn request_pump(&self) {
    self.pump_requested.store(true, Ordering::Release);
  }

  fn set_timer(&self, _token: u32, _delay: Duration) {}

  fn clear_timer(&self, _token: u32) {}
}

impl WasmHost for TestHost {
  fn now(&self) -> Duration {
    Duration::from_nanos(self.now_nanos.load(Ordering::Relaxed))
  }

  fn request_pump(&self) {
    self.pump_requested.store(true, Ordering::Release);
  }

  fn set_timer(&self, _token: u32, _delay: Duration) {}

  fn clear_timer(&self, _token: u32) {}
}

struct ProbeActor {
  started: Arc<AtomicBool>,
  stopped: Arc<AtomicBool>,
}

impl Actor for ProbeActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.started.store(true, Ordering::Release);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.store(true, Ordering::Release);
    Ok(())
  }
}

enum DrivenPump {
  Embassy(EmbassyPump),
  Wasm(WasmPump),
}

impl DrivenPump {
  fn pump(&mut self) -> Poll<DriveEnd> {
    match self {
      | Self::Embassy(pump) => pump.pump(),
      | Self::Wasm(pump) => pump.pump(),
    }
  }
}

struct ProbeClock(Arc<TestHost>);

impl Clock for ProbeClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.now_nanos.load(Ordering::Relaxed))
  }
}

struct LiveSystem {
  kind: PumpKind,
  host: Arc<TestHost>,
  part: Weak<ProbeClock>,
  system: Option<ActorSystem>,
  weak: WeakActorSystem,
  when_terminated: TerminationFuture,
  pump: Option<DrivenPump>,
  actor_stopped: Arc<AtomicBool>,
  returned: bool,
  driver_end: DriverEnd,
}

impl LiveSystem {
  fn start(kind: PumpKind) -> Self {
    let host = Arc::new(TestHost::default());
    let clock = Arc::new(ProbeClock(Arc::clone(&host)));
    let part = Arc::downgrade(&clock);
    let clock_setup = ClockSetup::new(clock);
    let mut system = match kind {
      | PumpKind::Embassy => {
        let embassy_host: Arc<dyn EmbassyHost> = Arc::clone(&host) as Arc<dyn EmbassyHost>;
        let setup =
          ActorSystemSetup::empty().with_setup(clock_setup).with_setup(EmbassyRuntimeSetup::new(embassy_host));
        ActorSystem::create_with_setup("SystemDriverLifetime", setup).expect("embassy system starts")
      },
      | PumpKind::Wasm => {
        let wasm_host: Arc<dyn WasmHost> = Arc::clone(&host) as Arc<dyn WasmHost>;
        let setup = ActorSystemSetup::empty().with_setup(clock_setup).with_setup(WasmRuntimeSetup::new(wasm_host));
        ActorSystem::create_with_setup("SystemDriverLifetime", setup).expect("wasm system starts")
      },
    };
    let actor_started = Arc::new(AtomicBool::new(false));
    let actor_stopped = Arc::new(AtomicBool::new(false));
    let (started_clone, stopped_clone) = (Arc::clone(&actor_started), Arc::clone(&actor_stopped));
    let probe = system.actor_of(Props::new(move || ProbeActor {
      started: Arc::clone(&started_clone),
      stopped: Arc::clone(&stopped_clone),
    }));
    drop(probe);
    for _ in 0..MAX_PUMP_TURNS {
      system.run_until_idle();
      if actor_started.load(Ordering::Acquire) {
        break;
      }
    }
    assert!(actor_started.load(Ordering::Acquire), "probe actor started on {kind:?}");
    let weak = system.downgrade();
    let when_terminated = system.when_terminated();
    host.take_pump_requested();
    Self {
      kind,
      host,
      part,
      system: Some(system),
      weak,
      when_terminated,
      pump: None,
      actor_stopped,
      returned: false,
      driver_end: DriverEnd::DrivePending,
    }
  }

  fn attach_driver(&mut self) {
    let system = self.system.as_ref().expect("owner holds system");
    let pump = match self.kind {
      | PumpKind::Embassy => DrivenPump::Embassy(EmbassyPump::attach(system).expect("embassy pump attaches")),
      | PumpKind::Wasm => DrivenPump::Wasm(WasmPump::attach(system).expect("wasm pump attaches")),
    };
    self.pump = Some(pump);
    self.driver_end = DriverEnd::DrivePending;
  }

  fn request_terminate(&mut self) {
    let system = self.system.as_ref().expect("owner holds system");
    drop(system.terminate());
  }

  fn fail_root(&mut self) {
    let system = self.system.as_mut().expect("owner holds system");
    let root = system.resolve_actor_ref(&system.guardian().path().parent());
    root.tell(Kill, system.dead_letters());
    if self.pump.is_some() {
      self.pump_to_idle();
    } else {
      for _ in 0..MAX_PUMP_TURNS {
        system.run_until_idle();
        if self.actor_stopped.load(Ordering::Acquire) {
          break;
        }
      }
    }
    assert!(self.actor_stopped.load(Ordering::Acquire), "probe actor stopped after root failure on {:?}", self.kind);
  }

  fn pump_to_idle(&mut self) {
    let pump = self.pump.as_mut().expect("driver attached");
    for _ in 0..MAX_PUMP_TURNS {
      self.host.take_pump_requested();
      match pump.pump() {
        | Poll::Ready(DriveEnd::Terminated(_)) => {
          self.driver_end = DriverEnd::DriveTerminated;
          self.host.take_pump_requested();
          return;
        },
        | Poll::Ready(DriveEnd::Released) => {
          self.driver_end = DriverEnd::DriveReleased;
          self.host.take_pump_requested();
          return;
        },
        | Poll::Pending => {
          if !self.host.pump_requested() {
            return;
          }
        },
      }
    }
    panic!("pump did not reach idle or finish within {MAX_PUMP_TURNS} turns on {:?}", self.kind);
  }

  fn drop_owner(&mut self) {
    let system = self.system.take().expect("owner holds system");
    drop(system);
    self.returned = true;
  }

  fn drop_driver(&mut self) {
    let pump = self.pump.take().expect("driver attached");
    drop(pump);
    self.host.take_pump_requested();
    self.driver_end = DriverEnd::DrivePending;
  }

  fn observe(&self) -> Observed {
    let completed = self.when_terminated.is_completed();
    let alive = self.weak.event_stream().is_some() || self.part.strong_count() > 0;
    let owner_gone = self.system.is_none();
    let kept = owner_gone && alive;
    let released = !completed && ((owner_gone && !alive) || self.driver_end == DriverEnd::DriveReleased);
    let driver_woken = self.pump.is_some() && self.host.pump_requested();
    Observed { returned: self.returned, kept, completed, released, driver_woken, driver_end: self.driver_end }
  }
}

struct SystemDriverLifetimeDriver {
  live: Option<LiveSystem>,
  trail: Rc<RefCell<Trail>>,
  seen_pumps: Rc<RefCell<BTreeSet<PumpKind>>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl SystemDriverLifetimeDriver {
  fn live(&mut self) -> &mut LiveSystem {
    self.live.as_mut().expect("walk has started a system")
  }
}

impl ReplayDriver for SystemDriverLifetimeDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.live = None,
      | "start" => {
        let kind: PumpKind = pick(step, "pump")?;
        self.seen_pumps.borrow_mut().insert(kind);
        self.live = Some(LiveSystem::start(kind));
      },
      | "attachDriver" => self.live().attach_driver(),
      | "requestTerminate" => self.live().request_terminate(),
      | "failRoot" => self.live().fail_root(),
      | "pumpToIdle" | "mutantDriverKeepsSystemAlive" => self.live().pump_to_idle(),
      | "dropOwner" | "mutantReleaseDoesNotWakeDriver" | "mutantRootFailureCompletes" | "mutantOwnerWaitsOnSelf" => {
        self.live().drop_owner()
      },
      | "dropDriver" | "mutantLeavingDriverDiscardsRef" => self.live().drop_driver(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SystemDriverLifetimeDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SystemDriverLifetimeDriver> for Compared<Observed> {
  fn from_driver(driver: &SystemDriverLifetimeDriver) -> QuintResult<Self> {
    let observed = driver.live.as_ref().map_or(
      Observed {
        returned: false,
        kept: false,
        completed: false,
        released: false,
        driver_woken: false,
        driver_end: DriverEnd::DrivePending,
      },
      LiveSystem::observe,
    );
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, BTreeSet<PumpKind>) {
  let (trail, seen_pumps) = (Rc::default(), Rc::default());
  let driver = SystemDriverLifetimeDriver { live: None, trail: Rc::clone(&trail), seen_pumps: Rc::clone(&seen_pumps) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let seen = seen_pumps.borrow().clone();
  (differences, seen)
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, seen_pumps) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "EmbassyPump and WasmPump follow system_driver_lifetime_boundary.qnt");
  assert!(seen_pumps.contains(&PumpKind::Embassy), "walks must cover EmbassyPump");
  assert!(seen_pumps.contains(&PumpKind::Wasm), "walks must cover WasmPump");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &[ExpectedDiff]); 5] = [
    ("LeavingDriverDiscardsRef", &[("kept", "true", "false"), ("completed", "false", "true")]),
    ("ReleaseDoesNotWakeDriver", &[("driverWoken", "false", "true")]),
    ("DriverKeepsSystemAlive", &[("kept", "true", "false")]),
    ("RootFailureCompletes", &[("completed", "true", "false")]),
    ("OwnerWaitsOnSelf", &[("returned", "false", "true")]),
  ];
  for (mutant, expected) in mutants {
    let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_driver_lifetime_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_driver_lifetime_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn system_driver_lifetime_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn system_driver_lifetime_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
