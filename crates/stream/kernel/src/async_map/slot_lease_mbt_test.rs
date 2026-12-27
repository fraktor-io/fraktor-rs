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

//! Replays the runs of `specs/impl/map_async_slot_pool_impl.qnt` in which a result comes under the
//! lease of an element that has left.
//!
//! The interpreter handles one input after the other, so no input brings such a lease about.
//! `tests/map_async_slot_pool_mbt_test.rs` therefore cannot play `settleLate` from outside. Here the
//! elements, the wakes and the inputs take the same way through `GraphInterpreter`, and `settleLate`
//! calls the completion of the running stage with the old lease. What an element holds is read from
//! the slots of that stage.

extern crate std;

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  format,
  rc::Rc,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::sync::{Arc, Mutex};

use fraktor_stream_kernel_domain::async_slots::SlotTenancy;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, StepView};
use quint_connect::{
  runner::{Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::{to_value, Value};

use crate::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

const SPEC: &str = "specs/impl/map_async_slot_pool_impl.qnt";
const CACHE: &str = "map_async_slot_pool_impl";
const EVENT_LIMIT: usize = 1_000;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// The slots of a running stage, and its way to complete a future.
pub(crate) trait LeasingStage {
  fn tenancies(&self) -> Vec<SlotTenancy>;

  /// Completes the future leased as `generation` of slot `index` with `element`.
  fn settle(&self, cx: &mut StageContext<'_>, index: usize, generation: u64, element: i64) -> Result<(), StreamError>;
}

/// The logic of a stage with a parallelism of two, and the state that the logic shares.
pub(crate) type Build = fn(Futures) -> (StageLogic, Box<dyn LeasingStage>);

#[derive(Default)]
struct Seen {
  ready: BTreeSet<i64>,
  wakers: BTreeMap<i64, Waker>,
  emitted: Vec<i64>,
}

/// Makes the future of each element.
#[derive(Clone, Default)]
pub(crate) struct Futures(Arc<Mutex<Seen>>);

impl Futures {
  pub(crate) fn of(&self, id: i64) -> UserFuture {
    UserFuture { id, seen: self.clone() }
  }

  fn with<R>(&self, f: impl FnOnce(&mut Seen) -> R) -> R {
    f(&mut self.0.lock().expect("seen"))
  }
}

/// Is ready once the run completed its element.
pub(crate) struct UserFuture {
  id: i64,
  seen: Futures,
}

impl Future for UserFuture {
  type Output = Result<i64, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.seen.with(|seen| {
      seen.wakers.insert(self.id, cx.waker().clone());
      if seen.ready.contains(&self.id) {
        Poll::Ready(Ok(self.id))
      } else {
        Poll::Pending
      }
    })
  }
}

/// Pushes nothing on its own.
struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// Takes every element at once.
struct Downstream(Futures);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let id: i64 = cx.grab(IN)?;
    self.0.with(|seen| seen.emitted.push(id));
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Unsent,
  Running,
  Emitted,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
struct Lease {
  phase: Phase,
  slot: usize,
  generation: u64,
}

/// The fields of the spec that the slots of the stage answer for.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  elements: BTreeMap<i64, Lease>,
  generations: BTreeMap<usize, u64>,
  made: usize,
}

struct World {
  interpreter: GraphInterpreter,
  stage: Box<dyn LeasingStage>,
  futures: Futures,
  leases: BTreeMap<i64, (usize, u64)>,
}

impl World {
  fn new(build: Build) -> Self {
    let futures = Futures::default();
    let (logic, stage) = build(futures.clone());
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    sink.set_in_handler(0, Box::new(Downstream(futures.clone())));
    let wires = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    let mut interpreter = GraphInterpreter::new(vec![upstream, logic, sink], wires);
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    Self { interpreter, stage, futures, leases: BTreeMap::new() }
  }

  /// Pushes the element and notes the slot that moved to its next generation.
  fn push(&mut self, id: i64) {
    let before = self.stage.tenancies();
    self.interpreter.with_stage_context(0, |cx| cx.push(OUT, id)).expect("upstream").expect("the stage pulled");
    self.interpreter.execute(EVENT_LIMIT);
    let after = self.stage.tenancies();
    let index = (0..after.len()).find(|index| before.get(*index) != after.get(*index)).expect("a leased slot");
    self.leases.insert(id, (index, after[index].generation()));
  }

  fn complete(&self, id: i64) {
    let waker = self.futures.with(|seen| {
      seen.ready.insert(id);
      seen.wakers[&id].clone()
    });
    waker.wake();
  }

  fn deliver(&mut self) {
    assert_eq!(self.interpreter.run_async_inputs(1, EVENT_LIMIT), 1, "an input is queued");
  }

  /// Completes the element once more, under the lease it had.
  fn settle_late(&mut self, id: i64) {
    let (index, generation) = self.leases[&id];
    let stage = &self.stage;
    let settled = self.interpreter.with_stage_context(1, |cx| stage.settle(cx, index, generation, id));
    settled.expect("the stage").expect("no protocol failure");
    self.interpreter.execute(EVENT_LIMIT);
  }

  fn observe(&self) -> Observation {
    let tenancies = self.stage.tenancies();
    let lease = |id| match self.leases.get(&id) {
      | None => Lease { phase: Phase::Unsent, slot: 0, generation: 0 },
      | Some(&(index, generation)) => {
        let phase = if tenancies[index].admits(generation) { Phase::Running } else { Phase::Emitted };
        Lease { phase, slot: index + 1, generation }
      },
    };
    let generation = |slot: usize| tenancies.get(slot - 1).map_or(0, |tenancy| tenancy.generation());
    Observation {
      elements: (1..=3).map(|id| (id, lease(id))).collect(),
      generations: (1..=2).map(|slot| (slot, generation(slot))).collect(),
      made: tenancies.len(),
    }
  }
}

#[derive(Debug, Default)]
pub(crate) struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
  emitted: Vec<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
pub(crate) struct Compared {
  state: Observation,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

/// Names the first place at which `actual` is not as `expected`.
fn difference(path: &str, expected: &Value, actual: &Value) -> Option<String> {
  match (expected, actual) {
    | (Value::Object(want), Value::Object(got)) if !want.contains_key("tag") => {
      want.iter().find_map(|(key, want)| difference(&format!("{path}.{key}"), want, got.get(key)?))
    },
    | _ => (expected != actual).then(|| format!("{path}: expected {expected}, got {actual}")),
  }
}

impl PartialEq for Compared {
  /// The state of the spec is on the left.
  fn eq(&self, actual: &Self) -> bool {
    let mut progress = actual.progress.as_ref().expect("the stage's state is on the right").borrow_mut();
    let path = format!("step {} {}", progress.steps - 1, progress.action);
    let found = difference(&path, &to_value(&self.state).unwrap(), &to_value(&actual.state).unwrap());
    assert_eq!(found.is_none(), self.state == actual.state, "a difference has a name");
    progress.difference = progress.difference.take().or(found);
    self.state == actual.state
  }
}

pub(crate) struct SlotLeases {
  build: Build,
  world: Option<World>,
  progress: Rc<RefCell<Progress>>,
}

fn element(step: &dyn StepView) -> i64 {
  let value = step.nondet_pick("element").expect("the action records its element");
  i64::deserialize(value.clone()).expect("an element")
}

impl ReplayDriver for SlotLeases {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_string();
    if step.action_taken() == "Init" {
      self.world = Some(World::new(self.build));
      return Ok(());
    }
    let world = self.world.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "Push" => world.push(element(step)),
      | "Complete" => world.complete(element(step)),
      | "Deliver" => world.deliver(),
      | "SettleLate" => world.settle_late(element(step)),
      | other => panic!("no run of these leases has the action {other}"),
    }
    progress.emitted = world.futures.with(|seen| seen.emitted.clone());
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    let world = self.world.as_ref().expect("`Init` comes first");
    Ok(Compared { state: world.observe(), progress: Some(self.progress.clone()) })
  }
}

impl State<SlotLeases> for Compared {
  fn from_driver(driver: &SlotLeases) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for SlotLeases {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// A driver for the stage of `build`, with the progress that `outcome` reads.
pub(crate) fn slot_leases(build: Build) -> (SlotLeases, Rc<RefCell<Progress>>) {
  let progress = Rc::new(RefCell::new(Progress::default()));
  (SlotLeases { build, world: None, progress: progress.clone() }, progress)
}

pub(crate) fn replay_cached(run: &str, driver: SlotLeases) -> QuintResult {
  ItfRunner::replay_entry(env!("CARGO_MANIFEST_DIR").as_ref(), &format!("{CACHE}/{run}"), driver)
}

/// How quint makes the trace of `run`.
pub(crate) fn live_run(run: &str) -> TestRunner<TestConfig> {
  let test = TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: "0x739".into() };
  TestRunner { test_name: run.into(), gen_config: test }
}

/// The number of states of a replayed `run` with what came out, or the first divergence.
pub(crate) fn outcome(
  run: &str,
  result: QuintResult,
  progress: &RefCell<Progress>,
) -> Result<(usize, Vec<i64>), String> {
  let Progress { steps, difference, emitted, .. } = progress.take();
  match (result, difference) {
    | (Ok(()), None) => Ok((steps, emitted)),
    | (Err(_), Some(difference)) => Err(difference),
    | (result, difference) => panic!("{run}: replay status {result:?}, difference {difference:?}"),
  }
}
