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

//! Model-based tests that replay `specs/event_stream_init.qnt` traces against
//! a real [`EventStream`] via `quint-connect`.
//!
//! Each trace gets a stream made from a system, three function references for
//! the unsubscribers `u_1..u_3` of the init callers, and two for the
//! subscribers. With `hasBoundary` false the system is dropped before the
//! stream is made, so the stream has no boundary. The system never runs: the
//! registration notices the stream posts stay on the boundary, and the driver
//! takes them from there.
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
//! A single thread cannot stop `install_unsubscriber_once` between its guard and
//! its read of the subscribers, so the driver reads them again at
//! `initSnapshotAndRegister`, where the model reads them. That the read comes
//! after the store inside `install_unsubscriber_once` is checked by the model
//! (`stepBugReverseSnapshot`), not here.
//!
//! The compared state: `hasBoundary` (whether the stream took a boundary),
//! `slot` (the installed unsubscriber),
//! `busSubs` (the subscription table), `winners` (callers whose install the
//! stream accepted, or whose `init_unsubscriber` answered `true`), and
//! `registeredBy` and `registeredFromInit` (the `Register` notices on the
//! boundary, by unsubscriber, the second only those posted by
//! `initSnapshotAndRegister`). `callerState`, `subState`, `lastAction`, and
//! the debug events (`initDebugs`, `loserDebugs`; the stream runs with debug
//! off) are not compared.
//!
//! The negative controls replay the spec's three broken steps against the same
//! driver: a check and store split over two guards, a snapshot taken before
//! the install, and an install before the boundary check. Each broken action
//! runs the stream's own step at that point, so the model and the stream part
//! where the broken step does something the stream does not.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::super::{EventStream, UnsubscriberNotice};
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  event::EventClass,
  executor::ShardBoundary,
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, pick_bool, pick_i64, rejected_as_named_with_start, run_mbt, ChannelBoundary},
};

use std::io;
const SPEC: &str = "../../crates/fraktor-actor/specs/event_stream_init.qnt";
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
  boundary: Arc<ChannelBoundary>,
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
    let mut system = ActorSystem::new("EventStreamInitMbt", boundary.clone());
    let weak = system.downgrade();
    let unsubscribers =
      [1, 2, 3].map(|t| system.function_ref(&format!("unsubscriber-{t}"), |_: Option<&ActorRef>, _: Message| {}));
    let subscribers =
      [1, 2].map(|s| system.function_ref(&format!("subscriber-{s}"), |_: Option<&ActorRef>, _: Message| {}));
    let system = if has_boundary {
      Some(system)
    } else {
      drop(system);
      None
    };
    let stream = EventStream::new(weak, false);
    // Notices the system posted while it started are not the stream's.
    while boundary.poll().is_some() {}
    Self { stream, boundary, _system: system, unsubscribers, subscribers }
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

  /// The `Register` notices posted since the last call, as `(t, s)` pairs.
  fn posted_registrations(&self) -> Vec<(i64, i64)> {
    let mut posted = Vec::new();
    while let Some(envelope) = self.boundary.poll() {
      let Some(notice) = envelope.message().downcast_ref::<UnsubscriberNotice>() else {
        continue;
      };
      if !notice.register {
        continue;
      }
      if let (Some(t), Some(s)) = (self.caller_of(&notice.unsubscriber), self.subscriber_id(&notice.subscriber)) {
        posted.push((t, s));
      }
    }
    posted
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
    world.stream.register_initial_subscribers(world.unsubscriber(t)?, world.stream.bus.subscribers());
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

impl Driver for EventStreamInitDriver {
  type State = EventStreamInitState;

  fn step(&mut self, step: &Step) -> Result {
    // Only the initial state picks `b`. When a trace ends in a deadlock,
    // quint 0.32 names that state after the step action instead of `init`.
    if step.nondet_picks.get("b").is_some() {
      self.init(pick_bool(step, "b")?);
      return Ok(());
    }
    match step.action_taken.as_str() {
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
}

// The broken step `step` must be rejected where `differs(model, rust)` holds:
// on what the rule it breaks decides (#979).
fn assert_rust_rejects(step: &str, differs: fn(&EventStreamInitState, &EventStreamInitState) -> bool) {
  let config = Config {
    test_name: format!("event_stream_init_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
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
    |step| step.nondet_picks.get("b").is_some(),
    Some(SAMPLES),
    |observed| run_test(observed, config),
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
