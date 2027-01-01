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

//! User values whose destructors panic while `groupedAdjacentByWeighted` refuses its arguments, compares two keys, or
//! goes away (#4148). A second panic while the first one unwinds would abort the process. So every case runs in a
//! child process.
//!
//! Pekko leaves such values to the garbage collector, which fails nobody. The refusal is
//! `GroupedAdjacentByWeighted.scala:41-43`. The comparison is outside both `try` blocks of `onPush`
//! (`GroupedAdjacentByWeighted.scala:61-109`), so its error fails the stage without the supervision decider
//! (`GraphInterpreter.scala:472,509-512`).

use std::{
  env,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

// Links the execution host.
use fraktor_actor as _;
use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{
    windowing::{GroupedAdjacentByWeightedStage, GroupedWeightedStage},
    FlowStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};

const IN_CHILD: &str = "FRAKTOR_GROUPED_ADJACENT_DROP_CHILD";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
/// No step of this test makes the interpreter handle as many events.
const EVENTS: usize = 1_000;
const MAX_WEIGHT: u64 = 9;

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A value of the user. Its drop counts itself and panics, also while another panic unwinds.
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    panic!("the drop of value {} panics (expected)", self.0.fetch_add(1, Ordering::SeqCst));
  }
}

/// Counts the drops of the bombs that it hands out.
#[derive(Default)]
struct Bombs {
  drops: Arc<AtomicUsize>,
  armed: usize,
}

impl Bombs {
  fn arm(&mut self, armed: bool) -> Option<Bomb> {
    self.armed += usize::from(armed);
    armed.then(|| Bomb(self.drops.clone()))
  }

  fn dropped(&self) -> usize {
    self.drops.load(Ordering::SeqCst)
  }

  /// Each bomb has gone, and only once.
  fn assert_all_dropped(&self, case: &str) {
    assert_eq!(self.dropped(), self.armed, "{case}");
  }
}

/// Makes a closure own `bomb`.
const fn own(_bomb: &Option<Bomb>) {}

type Numbers = GroupedAdjacentByWeightedStage<u32, u32>;

fn new(max_weight: u64, key: Option<Bomb>, cost: Option<Bomb>) -> Numbers {
  let of_key = move |number: &u32| {
    own(&key);
    *number
  };
  let of_cost = move |_: &u32| {
    own(&cost);
    1
  };
  GroupedAdjacentByWeightedStage::new(of_key, max_weight, of_cost)
}

fn try_new(max_weight: u64, key: Option<Bomb>, cost: Option<Bomb>) -> Numbers {
  let of_key = move |number: &u32| {
    own(&key);
    Ok::<_, StreamError>(*number)
  };
  let of_cost = move |_: &u32| {
    own(&cost);
    Ok(1)
  };
  GroupedAdjacentByWeightedStage::try_new(of_key, max_weight, of_cost)
}

/// Which of the two functions own a bomb.
const OWNERS: [(bool, bool); 3] = [(true, false), (false, true), (true, true)];

/// The caller gets the panic of the refusal, whichever function owns a value whose drop panics.
fn refuses_no_weight(build: fn(u64, Option<Bomb>, Option<Bomb>) -> Numbers) {
  for (in_key, in_cost) in OWNERS {
    let case = format!("a bomb in the key function: {in_key}, in the cost function: {in_cost}");
    eprintln!("{case}");
    let mut bombs = Bombs::default();
    let (key, cost) = (bombs.arm(in_key), bombs.arm(in_cost));
    let refusal = catch_unwind(AssertUnwindSafe(|| build(0, key, cost))).err().expect("no weight is refused");
    assert_eq!(refusal.downcast_ref::<&str>(), Some(&"maxWeight must be greater than 0"), "{case}");
    bombs.assert_all_dropped(&case);
  }
}

#[test]
fn new_refuses_no_weight_with_its_own_panic() {
  in_a_child_process("new_refuses_no_weight_with_its_own_panic", || refuses_no_weight(new));
}

#[test]
fn try_new_refuses_no_weight_with_its_own_panic() {
  in_a_child_process("try_new_refuses_no_weight_with_its_own_panic", || refuses_no_weight(try_new));
}

/// The same for the sibling whose constructor returns the refusal.
#[test]
fn grouped_weighted_returns_its_refusal() {
  in_a_child_process("grouped_weighted_returns_its_refusal", || {
    let mut bombs = Bombs::default();
    let bomb = bombs.arm(true);
    let cost = move |_: &u32| {
      own(&bomb);
      1
    };
    let refusal = GroupedWeightedStage::try_new(0, cost).err().expect("no weight is refused");
    assert_eq!(refusal.to_string(), "requirement failed: minWeight must be greater than 0");
    bombs.assert_all_dropped("the cost function");
  });
}

#[test]
fn a_stage_drops_both_of_its_functions() {
  in_a_child_process("a_stage_drops_both_of_its_functions", || {
    for build in [new, try_new] {
      let mut bombs = Bombs::default();
      let stage = build(MAX_WEIGHT, bombs.arm(true), bombs.arm(true));
      let copy = stage.clone();
      drop(stage);
      assert_eq!(bombs.dropped(), 0, "the copy has both functions");
      drop(copy);
      bombs.assert_all_dropped("both functions");
    }
  });
}

/// A key of the user. Comparing it raises `refusal`, if there is one.
struct Key {
  number: u32,
  refusal: Option<StreamError>,
  _bomb: Option<Bomb>,
}

impl PartialEq for Key {
  fn eq(&self, other: &Self) -> bool {
    if let Some(error) = self.refusal.as_ref().or(other.refusal.as_ref()) {
      panic_any(error.clone());
    }
    self.number == other.number
  }
}

/// An element of the user with the key that the key function makes of it.
struct Element {
  key: Mutex<Option<Key>>,
  _bomb: Option<Bomb>,
}

impl Element {
  fn new(number: u32, refusal: Option<StreamError>, key_bomb: Option<Bomb>, bomb: Option<Bomb>) -> Self {
    Self { key: Mutex::new(Some(Key { number, refusal, _bomb: key_bomb })), _bomb: bomb }
  }
}

type Failure = Arc<Mutex<Option<StreamError>>>;

struct Downstream(Failure);

impl InHandler for Downstream {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    panic!("no group is complete")
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    *self.0.lock().expect("failure") = Some(error);
    Ok(())
  }
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The running graph `Upstream ~> stage ~> Downstream`, whose decider would resume after any error.
struct Bench {
  graph: GraphInterpreter,
  asked: Arc<AtomicUsize>,
  failure: Failure,
}

impl Bench {
  /// The key function, the cost function and the decider own one of `bombs` each.
  fn start([in_key, in_cost, in_decider]: [Option<Bomb>; 3]) -> Self {
    let (asked, failure) = (Arc::new(AtomicUsize::new(0)), Failure::default());
    let questions = asked.clone();
    let attributes = Attributes::supervision_strategy(SupervisionDecider::new(move |_| {
      own(&in_decider);
      questions.fetch_add(1, Ordering::SeqCst);
      SupervisionDirective::Resume
    }));
    let key = move |element: &Element| {
      own(&in_key);
      element.key.lock().expect("key").take().expect("the key function runs once for each element")
    };
    let cost = move |_: &Element| {
      own(&in_cost);
      1
    };
    let env = MaterializationEnv::empty();
    let (stage, _) = GroupedAdjacentByWeightedStage::new(key, MAX_WEIGHT, cost)
      .create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env))
      .expect("the logic of the stage");
    drop(attributes);
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let mut downstream = StageLogic::new(vec![1], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(failure.clone())));
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    let mut graph = GraphInterpreter::new(vec![upstream, stage, downstream], connections);
    graph.init();
    graph.with_stage_context(2, |cx| cx.pull(IN).expect("the first demand"));
    graph.execute(EVENTS);
    Self { graph, asked, failure }
  }

  fn push(&mut self, element: Element) {
    self.graph.with_stage_context(0, |cx| cx.push(OUT, element).expect("the stage has asked for an element"));
    self.graph.execute(EVENTS);
  }
}

/// The stage has one open group and gets a second element, whose key raises an error when it is compared. `armed` says
/// which of the first key, the first element, the second key and the second element have a drop that panics.
fn fails_with_the_error_of_the_comparison(armed: [bool; 4]) {
  let case = format!("{armed:?}");
  eprintln!("{case}");
  let mut bombs = Bombs::default();
  let [first_key, first_element, second_key, second_element] = armed.map(|armed| bombs.arm(armed));
  let mut bench = Bench::start([None, None, None]);
  bench.push(Element::new(0, None, first_key, first_element));
  assert_eq!(bombs.dropped(), 0, "{case}: the stage holds the first key and element");
  let error = StreamError::from_message("the keys are not comparable");
  bench.push(Element::new(0, Some(error.clone()), second_key, second_element));
  let failure = bench.failure.lock().expect("failure").take().expect("the stream fails");
  assert!(failure.same_instance(&error), "{case}: the downstream got {failure:?}");
  assert_eq!(bench.asked.load(Ordering::SeqCst), 0, "{case}: the decider has no say");
  bombs.assert_all_dropped(&case);
}

#[test]
fn a_panicking_comparison_fails_the_stage_without_its_key() {
  in_a_child_process("a_panicking_comparison_fails_the_stage_without_its_key", || {
    fails_with_the_error_of_the_comparison([false, false, true, false]);
  });
}

#[test]
fn a_panicking_comparison_fails_the_stage_without_its_element() {
  in_a_child_process("a_panicking_comparison_fails_the_stage_without_its_element", || {
    fails_with_the_error_of_the_comparison([false, false, false, true]);
  });
}

#[test]
fn a_panicking_comparison_fails_the_stage_without_any_value() {
  in_a_child_process("a_panicking_comparison_fails_the_stage_without_any_value", || {
    fails_with_the_error_of_the_comparison([false, false, true, true]);
    fails_with_the_error_of_the_comparison([true; 4]);
  });
}

/// The functions, the decider, the key and the elements of the open group go one by one with the handler.
#[test]
fn a_running_stage_drops_every_value_that_it_holds() {
  in_a_child_process("a_running_stage_drops_every_value_that_it_holds", || {
    let mut bombs = Bombs::default();
    let mut bench = Bench::start([(); 3].map(|()| bombs.arm(true)));
    for _ in 0..2 {
      bench.push(Element::new(0, None, None, bombs.arm(true)));
    }
    bench.push(Element::new(0, None, bombs.arm(true), bombs.arm(true)));
    assert_eq!(bombs.dropped(), 0, "the stage holds every value");
    drop(bench);
    bombs.assert_all_dropped("the running stage");
  });
}
