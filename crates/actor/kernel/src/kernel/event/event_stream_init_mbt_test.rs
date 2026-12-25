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

//! Model-based tests that replay `specs/impl/event_stream_init_impl.qnt` traces against
//! a real [`EventStream`] via `quint-connect`.
//!
//! Each trace gets a stream made from a system, three recording function
//! references for the unsubscribers `u_1..u_3` of the init callers, and two for
//! the subscribers. With `hasBoundary` false the system is dropped before the
//! stream is made, so the stream has no boundary. Each candidate unsubscriber
//! downcasts every `Register` sent to it via `tell` and records `(t, s)`.
//!
//! Every action calls the step of the stream the model names, from this module,
//! which sits inside `event_stream`:
//!
//! - `initNoBoundary(t)`, `initReject(t)`: `init_unsubscriber(u_t)`.
//! - `initInstall(t)`: `install_unsubscriber_once(u_t)`, the guarded check and
//!   store. The subscribers it reads after the guard are not used, see below.
//! - `initSnapshotAndRegister(t)`: `bus.subscribers()` and
//!   `register_initial_subscribers(u_t, ..)`, for a `t` whose install
//!   succeeded.
//! - `subscribeAdd(c, s)`: `bus.subscribe`; `subscribeRegister(c)`:
//!   `register_with_unsubscriber`, the two steps of `subscribe`.
//!
//! The compared state: `hasBoundary` (whether the stream took a boundary),
//! `slot` (the installed unsubscriber), `busSubs` (the subscription table),
//! `winners` (callers whose install the stream accepted, or whose
//! `init_unsubscriber` answered `true`), and `registeredBy` and
//! `registeredFromInit` (the `Register` messages delivered to each unsubscriber,
//! the second only those sent by `initSnapshotAndRegister`).
//!
//! The negative controls replay the spec's three broken steps from a temporary
//! copy whose `invariant contractKept =` is rewritten to `val contractKept =`
//! so Quint produces the violating trace for Rust to reject on the diverging
//! field.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};
use core::mem;
use std::{
  env, fs,
  io::{self, ErrorKind},
  path::PathBuf,
  process,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use super::super::EventStream;
use crate::kernel::event::event_stream_unsubscriber::Register;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, pick_bool, pick_i64, rejected_as_named_with_start, run_mbt, ChannelBoundary},
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/event_stream_init_impl.qnt";
const CONTRACT_SPEC: &str = "../../crates/actor/bundle/specs/interface/event_stream_unsubscriber_contract.qnt";
const SEED: &str = "0x462";
const SAMPLES: usize = 80;
const STEPS: usize = 20;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct EventStreamInitState {
  #[serde(rename = "hasBoundary")]
  has_boundary: bool,
  slot: i64,
  #[serde(rename = "busSubs")]
  bus_subs: BTreeSet<i64>,
  winners: BTreeSet<i64>,
  #[serde(rename = "registeredBy")]
  registered_by: BTreeMap<i64, BTreeSet<i64>>,
  #[serde(rename = "registeredFromInit")]
  registered_from_init: BTreeMap<i64, BTreeSet<i64>>,
}

struct World {
  stream: EventStream,
  recorded: Arc<Mutex<Vec<(i64, i64)>>>,
  /// Kept while the stream should have a boundary.
  _system: Option<ActorSystem>,
  /// `u_1..u_3`, indexed by `t - 1`.
  unsubscribers: [ActorRef; 3],
  /// Subscribers 1 and 2, indexed by `s - 1`.
  subscribers: [ActorRef; 2],
}

impl World {
  fn new(has_boundary: bool) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let mut system = ActorSystem::new("EventStreamInitMbt", boundary);
    let weak = system.downgrade();
    let subscribers =
      [1, 2].map(|s| system.function_ref(&format!("subscriber-{s}"), |_: Option<&ActorRef>, _: Message| {}));
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let unsubscribers = [1_i64, 2, 3].map(|t| {
      let recorded = Arc::clone(&recorded);
      let subscribers = subscribers.clone();
      system.function_ref(&format!("unsubscriber-{t}"), move |_: Option<&ActorRef>, message: Message| {
        let Some(register) = message.downcast_ref::<Register>() else {
          return;
        };
        if let Some(s) = subscribers.iter().position(|candidate| candidate == register.actor()) {
          recorded.lock().push((t, s as i64 + 1));
        }
      })
    });
    let system = if has_boundary {
      Some(system)
    } else {
      drop(system);
      None
    };
    let stream = EventStream::new(weak, false);
    Self { stream, recorded, _system: system, unsubscribers, subscribers }
  }

  fn unsubscriber(&self, t: i64) -> Result<ActorRef> {
    index(t, 3).map(|i| self.unsubscribers[i].clone())
  }

  fn subscriber(&self, s: i64) -> Result<ActorRef> {
    index(s, 2).map(|i| self.subscribers[i].clone())
  }

  fn caller_of(&self, unsubscriber: &ActorRef) -> Option<i64> {
    self.unsubscribers.iter().position(|u| u == unsubscriber).map(|i| i as i64 + 1)
  }

  fn subscriber_id(&self, subscriber: &ActorRef) -> Option<i64> {
    self.subscribers.iter().position(|s| s == subscriber).map(|i| i as i64 + 1)
  }

  /// The `Register` messages sent since the last call, as `(t, s)` pairs.
  fn posted_registrations(&self) -> Vec<(i64, i64)> {
    mem::take(&mut *self.recorded.lock())
  }
}

fn index(id: i64, len: usize) -> Result<usize> {
  usize::try_from(id - 1)
    .ok()
    .filter(|i| *i < len)
    .ok_or_else(|| io::Error::other(format!("id `{id}` out of range")).into())
}

#[derive(Default)]
struct EventStreamInitDriver {
  world: Option<World>,
  has_boundary: bool,
  winners: BTreeSet<i64>,
  /// Callers whose install the stream accepted and that have not taken their
  /// snapshot yet.
  installed: BTreeSet<i64>,
  /// The subscriber each subscribe caller added and has not registered yet.
  adding: BTreeMap<i64, i64>,
  registered_by: BTreeMap<i64, BTreeSet<i64>>,
  registered_from_init: BTreeMap<i64, BTreeSet<i64>>,
}

impl EventStreamInitDriver {
  fn world(&self) -> Result<&World> {
    self.world.as_ref().ok_or_else(|| io::Error::other("no stream before init").into())
  }

  fn init(&mut self, has_boundary: bool) {
    self.world = None;
    self.world = Some(World::new(has_boundary));
    self.has_boundary = has_boundary;
    self.winners.clear();
    self.installed.clear();
    self.adding.clear();
    let empty: BTreeMap<i64, BTreeSet<i64>> = (1..=3).map(|t| (t, BTreeSet::new())).collect();
    self.registered_by = empty.clone();
    self.registered_from_init = empty;
  }

  /// `init_unsubscriber(u_t)` as a whole.
  fn init_unsubscriber(&mut self, t: i64) -> Result {
    let world = self.world()?;
    if world.stream.init_unsubscriber(world.unsubscriber(t)?) {
      self.winners.insert(t);
    }
    self.take_registrations(false)
  }

  /// The guarded check and store of `install_unsubscriber_once(u_t)`.
  fn install(&mut self, t: i64) -> Result {
    let world = self.world()?;
    if world.stream.install_unsubscriber_once(world.unsubscriber(t)?).is_ok() {
      self.installed.insert(t);
    }
    Ok(())
  }

  fn snapshot_and_register(&mut self, t: i64) -> Result {
    if !self.installed.remove(&t) {
      return Ok(());
    }
    self.winners.insert(t);
    let world = self.world()?;
    EventStream::register_initial_subscribers(world.unsubscriber(t)?, world.stream.bus.subscribers());
    self.take_registrations(true)
  }

  fn subscribe_add(&mut self, c: i64, s: i64) -> Result {
    let world = self.world()?;
    world.stream.bus.subscribe(Some(world.subscriber(s)?), EventClass::of::<i32>());
    self.adding.insert(c, s);
    Ok(())
  }

  fn subscribe_register(&mut self, c: i64) -> Result {
    let s = self.adding.remove(&c).ok_or_else(|| io::Error::other(format!("caller `{c}` added nothing")))?;
    let world = self.world()?;
    world.stream.register_with_unsubscriber(&world.subscriber(s)?);
    self.take_registrations(false)
  }

  fn take_registrations(&mut self, from_init: bool) -> Result {
    let posted = self.world()?.posted_registrations();
    for (t, s) in posted {
      self.registered_by.entry(t).or_default().insert(s);
      if from_init {
        self.registered_from_init.entry(t).or_default().insert(s);
      }
    }
    Ok(())
  }
}

impl State<EventStreamInitDriver> for EventStreamInitState {
  fn from_driver(driver: &EventStreamInitDriver) -> Result<Self> {
    let world = driver.world()?;
    let slot = world.stream.setup.with(|setup| setup.unsubscriber.clone());
    let slot = match slot {
      | Some(unsubscriber) => world.caller_of(&unsubscriber).unwrap_or(-1),
      | None => 0,
    };
    let bus_subs = world.stream.bus.subscribers().iter().filter_map(|s| world.subscriber_id(s)).collect();
    Ok(Self {
      has_boundary: world.stream.boundary.is_some(),
      slot,
      bus_subs,
      winners: driver.winners.clone(),
      registered_by: driver.registered_by.clone(),
      registered_from_init: driver.registered_from_init.clone(),
    })
  }
}

impl ReplayDriver for EventStreamInitDriver {
  type State = EventStreamInitState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    // Only the initial state picks `b`. When a trace ends in a deadlock,
    // quint names that state after the step action instead of `init`.
    if step.nondet_pick("b").is_some() {
      self.init(pick_bool(step, "b")?);
      return Ok(());
    }
    match step.action_taken() {
      | "initNoBoundary" | "initReject" => self.init_unsubscriber(pick_i64(step, "t")?),
      | "initInstall" | "bugStoreAfterCheck" => self.install(pick_i64(step, "t")?),
      | "initSnapshotAndRegister" => self.snapshot_and_register(pick_i64(step, "t")?),
      | "subscribeAdd" => self.subscribe_add(pick_i64(step, "c")?, pick_i64(step, "s")?),
      | "subscribeRegister" => self.subscribe_register(pick_i64(step, "c")?),
      // The broken steps. A check alone, or a snapshot alone, changes nothing
      // in the stream.
      | "bugCheckEmpty" | "bugSnapshotBeforeInstall" => Ok(()),
      | "bugInstallFromSnapshot" => self.init_unsubscriber(pick_i64(step, "t")?),
      | "bugInstallBeforeBoundaryCheck" => {
        let t = pick_i64(step, "t")?;
        if self.has_boundary {
          self.install(t)
        } else {
          self.init_unsubscriber(t)
        }
      },
      | other => Err(io::Error::other(format!("unexpected event stream init action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EventStreamInitDriver {
  type State = EventStreamInitState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

struct NegativeControlSpec {
  dir: PathBuf,
  spec_path: PathBuf,
}

impl NegativeControlSpec {
  fn prepare(label: &str) -> Self {
    let base = env::temp_dir();
    let pid = process::id();
    let mut attempt = 0_u32;
    let dir = loop {
      let candidate = base.join(format!("fraktor-init-neg-{label}-{pid}-{attempt}"));
      match fs::create_dir(&candidate) {
        | Ok(()) => break candidate,
        | Err(err) if err.kind() == ErrorKind::AlreadyExists => attempt += 1,
        | Err(err) => panic!("create temp dir {}: {err}", candidate.display()),
      }
    };
    let source = fs::read_to_string(SPEC).expect("read event stream init spec");
    fs::copy(CONTRACT_SPEC, dir.join("event_stream_unsubscriber_contract.qnt")).expect("copy contract spec");
    let spec_path = dir.join("event_stream_init_impl.qnt");
    let relaxed = source
      .replace(
        "../../../bundle/specs/interface/event_stream_unsubscriber_contract",
        "./event_stream_unsubscriber_contract",
      )
      .replace("invariant contractKept =", "val contractKept =");
    fs::write(&spec_path, relaxed).expect("write negative control spec copy");
    Self { dir, spec_path }
  }

  fn path_str(&self) -> String {
    self.spec_path.to_str().expect("UTF-8 temp spec path").into()
  }
}

impl Drop for NegativeControlSpec {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.dir));
  }
}

// The broken step `step` must be rejected where `differs(model, rust)` holds:
// on what the rule it breaks decides (#979).
fn assert_rust_rejects(step: &str, differs: fn(&EventStreamInitState, &EventStreamInitState) -> bool) {
  let temp = NegativeControlSpec::prepare(step);
  let config = Config {
    test_name: format!("event_stream_init_{step}"),
    gen_config: RunConfig {
      spec: temp.path_str(),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named_with_start(
    step,
    EventStreamInitDriver::default(),
    None,
    differs,
    |step| step.nondet_pick("b").is_some(),
    Some(SAMPLES),
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_init_matches_quint_spec() {
  run_mbt("event_stream_init_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, EventStreamInitDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_split_the_check_and_the_store() {
  assert_rust_rejects("stepBugCheckStoreSplit", |model, rust| model.slot != rust.slot);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_install_from_an_earlier_snapshot() {
  // The install registers the subscribers of its earlier snapshot.
  assert_rust_rejects("stepBugReverseSnapshot", |model, rust| {
    (&model.registered_by, &model.registered_from_init) != (&rust.registered_by, &rust.registered_from_init)
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_install_without_a_boundary() {
  assert_rust_rejects("stepBugNoBoundaryGuard", |model, rust| model.slot != rust.slot);
}
