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

//! Replays `specs/impl/map_async_slot_pool_impl.qnt` over `MapAsyncStage` and
//! `MapAsyncUnorderedStage` on `GraphInterpreter`.
//!
//! A user's future sees the slot of its element: two elements share a slot exactly when their
//! wakers wake the same task (`Waker::will_wake`).

extern crate fraktor_actor;

use std::{
  cell::RefCell,
  collections::BTreeMap,
  future::Future,
  pin::Pin,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
};

use fraktor_stream_kernel::{
  async_map::{map_async::MapAsyncStage, map_async_unordered::MapAsyncUnorderedStage},
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
  },
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::{to_value, Value};

const SPEC: &str = "specs/impl/map_async_slot_pool_impl.qnt";
const CACHE: &str = "map_async_slot_pool_impl";
const EVENT_LIMIT: usize = 1_000;
const PARALLELISM: i32 = 2;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("aSlotServesTheNextElementTest", 8),
  ("aLateWakeOfAFreeSlotIsForgottenTest", 9),
  ("aLateWakePollsTheNextFutureOnceMoreTest", 9),
  ("anOrderedPushOpensTheGateTest", 9),
  ("anUnorderedPushOpensTheGateTest", 6),
  ("aWakeDuringTheFirstPollIsKeptTest", 5),
  ("anOrderedResultKeepsItsSlotTest", 10),
  ("anUnorderedResultFreesItsSlotTest", 10),
];

const MUTANTS: &[(&str, &str)] = &[
  // The stage opens the gate, so the wake of the second future has its input.
  ("mutantGateStaysClosedTest", "step 4 Complete.queued: expected 0, got 1"),
  // The late input polls the second future once more, and that one goes on.
  (
    "mutantLateInputEndsTheNextElementTest",
    r#"step 6 Deliver.elements.2.phase: expected {"tag":"Emitted"}, got {"tag":"Running"}"#,
  ),
  // The second element takes the slot that the first one left.
  ("mutantPushMakesASlotTest", "step 2 Push.elements.2.slot: expected 2, got 1"),
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  Ordered,
  Unordered,
}

/// What a future does in its first poll.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum How {
  Waits,
  WakesAndWaits,
  IsReady,
  WakesAndIsReady,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Unsent,
  Running,
  Waiting,
  Emitted,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Element {
  phase: Phase,
  slot: usize,
  polls: usize,
}

/// The fields of the spec that the production code answers for.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  elements: BTreeMap<i64, Element>,
  queued: usize,
  made: usize,
}

/// What the futures saw, and what came out of the stage.
#[derive(Default)]
struct Seen {
  elements: BTreeMap<i64, Element>,
  /// One waker for each slot, in the order the stage made them.
  slots: Vec<Waker>,
  ready: BTreeMap<i64, bool>,
}

type Shared = Arc<Mutex<Seen>>;

struct UserFuture {
  id: i64,
  how: How,
  seen: Shared,
}

impl Future for UserFuture {
  type Output = Result<i64, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut seen = self.seen.lock().expect("seen");
    let slot = seen.slots.iter().position(|waker| waker.will_wake(cx.waker())).unwrap_or_else(|| {
      seen.slots.push(cx.waker().clone());
      seen.slots.len() - 1
    });
    let ready = seen.ready.get(&self.id).copied().unwrap_or(matches!(self.how, How::IsReady | How::WakesAndIsReady));
    let element = seen.elements.get_mut(&self.id).expect("a pushed element");
    assert!(element.phase == Phase::Running, "polled again after it was ready");
    element.slot = slot + 1;
    element.polls += 1;
    if ready {
      element.phase = Phase::Waiting;
    }
    let is_first = element.polls == 1;
    drop(seen);
    if is_first && matches!(self.how, How::WakesAndWaits | How::WakesAndIsReady) {
      cx.waker().wake_by_ref();
    }
    if ready {
      Poll::Ready(Ok(self.id))
    } else {
      Poll::Pending
    }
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
struct Downstream<F>(F);

impl<F: FnMut(i64) + Send> InHandler for Downstream<F> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let id: i64 = cx.grab(IN)?;
    (self.0)(id);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

/// `source -> mapAsync(parallelism) or mapAsyncUnordered(parallelism) -> downstream`.
fn graph<In: Send + 'static, Fut: Future<Output = Result<i64, StreamError>> + Send + 'static>(
  operator: Operator,
  parallelism: i32,
  f: impl Fn(In) -> Result<Fut, StreamError> + Send + Sync + 'static,
  emit: impl FnMut(i64) + Send + 'static,
) -> GraphInterpreter {
  let stage = match operator {
    | Operator::Ordered => MapAsyncStage::new(parallelism, f).unwrap().build_stage_logic(0, 1).0,
    | Operator::Unordered => MapAsyncUnorderedStage::new(parallelism, f).unwrap().build_stage_logic(0, 1).0,
  };
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream));
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(Downstream(emit)));
  let mut interpreter = GraphInterpreter::new(
    vec![upstream, stage, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interpreter.init();
  interpreter.execute(EVENT_LIMIT);
  interpreter
}

struct World {
  interpreter: GraphInterpreter,
  seen: Shared,
}

impl World {
  fn new(operator: Operator) -> Self {
    let seen = Shared::default();
    let made = seen.clone();
    let f = move |(id, how): (i64, How)| Ok(UserFuture { id, how, seen: made.clone() });
    let out = seen.clone();
    let emit = move |id| {
      out.lock().expect("seen").elements.get_mut(&id).expect("a pushed element").phase = Phase::Emitted;
    };
    Self { interpreter: graph(operator, PARALLELISM, f, emit), seen }
  }

  fn push(&mut self, id: i64, how: How) {
    let element = Element { phase: Phase::Running, slot: 0, polls: 0 };
    self.seen.lock().expect("seen").elements.insert(id, element);
    self.interpreter.with_stage_context(0, |cx| cx.push(OUT, (id, how))).expect("upstream").expect("the stage pulled");
    self.interpreter.execute(EVENT_LIMIT);
  }

  /// Wakes the slot that the element has or had.
  fn wake(&self, id: i64) {
    let waker = {
      let seen = self.seen.lock().expect("seen");
      seen.slots[seen.elements[&id].slot - 1].clone()
    };
    waker.wake();
  }

  fn deliver(&mut self) {
    assert_eq!(self.interpreter.run_async_inputs(1, EVENT_LIMIT), 1, "an input is queued");
  }

  fn observe(&self) -> Observation {
    let seen = self.seen.lock().expect("seen");
    let mut elements = seen.elements.clone();
    for id in 1..=3 {
      elements.entry(id).or_insert(Element { phase: Phase::Unsent, slot: 0, polls: 0 });
    }
    Observation { elements, queued: self.interpreter.async_inputs().len(), made: seen.slots.len() }
  }
}

#[derive(Debug, Default)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
struct Compared {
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
    let is_same = found.is_none();
    assert_eq!(is_same, self.state == actual.state, "a difference has a name");
    if progress.difference.is_none() {
      progress.difference = found;
    }
    is_same
  }
}

struct SlotPool {
  world: Option<World>,
  progress: Rc<RefCell<Progress>>,
}

fn pick<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} records {name}", step.action_taken()));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{}.{name}: {error}", step.action_taken()))
}

impl ReplayDriver for SlotPool {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_owned();
    if step.action_taken() == "Init" {
      self.world = Some(World::new(pick(step, "operator")));
      return Ok(());
    }
    let world = self.world.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "Push" => world.push(pick(step, "element"), pick(step, "how")),
      | "Complete" => {
        let id = pick(step, "element");
        world.seen.lock().expect("seen").ready.insert(id, true);
        world.wake(id);
      },
      | "WakeLate" => world.wake(pick(step, "element")),
      | "Deliver" => world.deliver(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    let world = self.world.as_ref().expect("`Init` comes first");
    Ok(Compared { state: world.observe(), progress: Some(self.progress.clone()) })
  }
}

impl State<SlotPool> for Compared {
  fn from_driver(driver: &SlotPool) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for SlotPool {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `run`, and gives its number of states or the first divergence.
fn replay(run: &str, mode: ReplayMode) -> Result<usize, String> {
  let progress = Rc::new(RefCell::new(Progress::default()));
  let driver = SlotPool { world: None, progress: progress.clone() };
  let result = match mode {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(env!("CARGO_MANIFEST_DIR").as_ref(), &format!("{CACHE}/{run}"), driver)
    },
    | ReplayMode::Live => {
      let test =
        TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: "0x739".into() };
      run_test(driver, TestRunner { test_name: run.into(), gen_config: test })
    },
  };
  let mut progress = progress.borrow_mut();
  match (result, progress.difference.take()) {
    | (Ok(()), None) => Ok(progress.steps),
    | (Err(_), Some(difference)) => Err(difference),
    | (result, difference) => panic!("{run}: replay status {result:?}, difference {difference:?}"),
  }
}

fn assert_follows_the_runs(mode: ReplayMode) {
  for (run, states) in RUNS {
    assert_eq!(replay(run, mode), Ok(*states), "{run}");
  }
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (run, difference) in MUTANTS {
    assert_eq!(replay(run, mode), Err((*difference).to_owned()), "{run}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn map_async_slot_pool_follows_the_runs() {
  assert_follows_the_runs(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn map_async_slot_pool_rejects_each_mutant() {
  assert_rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a
/// divergence.
#[test]
fn map_async_slot_pool_follows_the_cached_runs() {
  assert_follows_the_runs(ReplayMode::Cache);
}

#[test]
fn map_async_slot_pool_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

/// A future that another thread completes.
struct Remote {
  id: i64,
  ready: Arc<AtomicBool>,
  /// Taken by the first poll. The stage polls with the same waker every time.
  request: Option<mpsc::Sender<(Arc<AtomicBool>, Waker)>>,
  sent: Arc<AtomicUsize>,
}

impl Future for Remote {
  type Output = Result<i64, StreamError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if let Some(request) = self.request.take() {
      self.sent.fetch_add(1, Ordering::SeqCst);
      request.send((self.ready.clone(), cx.waker().clone())).expect("the other thread runs");
      return Poll::Pending;
    }
    if self.ready.load(Ordering::SeqCst) {
      Poll::Ready(Ok(self.id))
    } else {
      Poll::Pending
    }
  }
}

/// Every future is completed from another thread, which wakes the wakers of earlier elements
/// around it. An element is pushed only after a batch of inputs, so that late wakes find free slots
/// as well. Returns what came out, and fails if the stage waits for a wake that was lost.
fn run_with_late_wakes(operator: Operator, last: i64) -> Vec<i64> {
  let (request, requests) = mpsc::channel::<(Arc<AtomicBool>, Waker)>();
  let sent = Arc::new(AtomicUsize::new(0));
  let handled = Arc::new(AtomicUsize::new(0));
  let done = handled.clone();
  let completing = thread::spawn(move || {
    let mut earlier: Vec<Waker> = Vec::new();
    for (ready, waker) in requests {
      earlier.iter().for_each(Waker::wake_by_ref);
      ready.store(true, Ordering::SeqCst);
      waker.wake_by_ref();
      earlier.iter().for_each(Waker::wake_by_ref);
      earlier.truncate(3);
      earlier.insert(0, waker);
      done.fetch_add(1, Ordering::SeqCst);
    }
  });
  let emitted = Arc::new(Mutex::new(Vec::new()));
  let out = emitted.clone();
  let started = sent.clone();
  let f = move |id| Ok(Remote { id, ready: Arc::default(), request: Some(request.clone()), sent: started.clone() });
  let mut interpreter = graph(operator, 4, f, move |id| out.lock().expect("emitted").push(id));
  let mut next = 1;
  while emitted.lock().expect("emitted").len() < usize::try_from(last).unwrap() {
    let is_wanted = interpreter.with_stage_context(0, |cx| cx.is_available_out(OUT)).expect("upstream");
    if is_wanted && next <= last {
      let pushed = interpreter.with_stage_context(0, |cx| cx.push(OUT, next));
      pushed.expect("upstream").expect("the stage pulled");
      interpreter.execute(EVENT_LIMIT);
      next += 1;
    }
    // Read before the queue: a wake that was handled has queued its input.
    let all_handled = handled.load(Ordering::SeqCst) == sent.load(Ordering::SeqCst);
    let queued = interpreter.async_inputs().len();
    assert!(queued > 0 || !all_handled, "a wake was lost after {:?}", emitted.lock().expect("emitted").last());
    if queued == 0 {
      thread::yield_now();
    } else {
      interpreter.run_async_inputs(queued, EVENT_LIMIT);
    }
  }
  drop(interpreter);
  completing.join().expect("the other thread ends with the stage");
  let emitted = emitted.lock().expect("emitted").clone();
  emitted
}

#[test]
fn late_wakes_from_another_thread_lose_no_element_in_order() {
  assert_eq!(run_with_late_wakes(Operator::Ordered, 5_000), (1..=5_000).collect::<Vec<_>>());
}

#[test]
fn late_wakes_from_another_thread_lose_no_element_without_order() {
  let mut emitted = run_with_late_wakes(Operator::Unordered, 5_000);
  emitted.sort_unstable();
  assert_eq!(emitted, (1..=5_000).collect::<Vec<_>>());
}
