// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/fusing/GraphInterpreterSpec.scala` (#1886).
//!
//! The operators are the production ones.
//!
//! One of the 14 cases is open. `GraphInterpreterSpec.scala:337` expects `activeStage` to still name the stage that ran
//! last while the interpreter is suspended. Pekko resets it at the next event or in `finish`
//! (`GraphInterpreter.scala:394,650,821`), but `GraphInterpreter` here resets it after each event. The rest of that case
//! runs in `release_all_stage_references_when_finishing_an_active_interpreter`.

extern crate fraktor_actor;

use std::{
  fmt::Debug,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Flow,
  error::StreamError,
  graph_ops::{
    junction::{Balance, Broadcast, Merge},
    zip_unzip::Zip,
    Detacher, GraphDsl, GraphStage,
  },
  interpreter::{Connection, ConnectionSnapshotState, GraphInterpreter},
  operators::{FlowStage, MapStage},
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit, GraphSinkProbe, GraphSourceProbe, InterpreterTestEvent,
};

use core::iter;

/// Far more events than a case makes (`interpreter.execute(Int.MaxValue)`).
const LIMIT: usize = 100_000;

fn request_one(source: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::RequestOne(source.into())
}

fn on_next(sink: &str, element: impl Debug) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext(sink.into(), format!("{element:?}"))
}

/// The `builder(..)` of `TestSetup`: the graph and the log that its probes share.
struct Assembly {
  graph: GraphDsl,
  events: Arc<Mutex<Vec<InterpreterTestEvent>>>,
}

impl Assembly {
  fn new() -> Self {
    Self { graph: GraphDsl::new(), events: Arc::new(Mutex::new(Vec::new())) }
  }

  fn add<G: GraphStage>(&mut self, stage: G) -> G::Shape {
    self.graph.add(stage)
  }

  /// `connect(new UpstreamProbe[T](label), inlet)`.
  fn source<T: Send + 'static>(&mut self, label: &str, inlet: Inlet<T>) -> usize {
    let probe = self.graph.add(GraphSourceProbe::<T>::new(label, self.events.clone()));
    self.connect(probe, inlet);
    probe.stage()
  }

  /// `connect(outlet, new DownstreamProbe[T](label))`.
  fn sink<T: Debug + Send + 'static>(&mut self, outlet: Outlet<T>, label: &str) -> usize {
    let probe = self.graph.add(GraphSinkProbe::<T>::new(label, self.events.clone()));
    self.connect(outlet, probe);
    probe.stage()
  }

  fn connect<T>(&mut self, outlet: Outlet<T>, inlet: Inlet<T>) {
    self.graph.connect(outlet, inlet).expect("the ports are free");
  }

  /// `init()`, which runs `preStart` and no event.
  fn init(self) -> Running {
    let graph = self.graph.build_closed().expect("a closed graph");
    let (interpreter, _) = graph.materialize(&MaterializationEnv::empty()).expect("the stages are created");
    Running(GraphInterpreterSpecKit::from_interpreter(interpreter, self.events))
  }
}

struct Running(GraphInterpreterSpecKit);

impl Running {
  fn on_next<T: Send + 'static>(&mut self, source: usize, element: T) {
    self.0.push_upstream(source, element, LIMIT);
  }

  fn request_one(&mut self, sink: usize) {
    self.0.request_downstream(sink, LIMIT);
  }

  /// `lastEvents() should ===(Set(expected))`, which also rejects an event that came twice.
  #[track_caller]
  fn expect_events(&mut self, expected: &[InterpreterTestEvent]) {
    let events = self.0.last_events();
    let same = events.len() == expected.len() && expected.iter().all(|event| events.contains(event));
    assert!(same, "expected {expected:?} in any order, got {events:?}");
  }

  /// `logics.foreach(logic => logic should not be null)`.
  #[track_caller]
  fn expect_no_stage_released(&self) {
    let labels = self.0.interpreter().to_snapshot().stage_labels;
    assert!(labels.iter().all(|label| label != "<completed>"), "{labels:?}");
  }

  /// All stages and all connections have been released.
  #[track_caller]
  fn expect_released(&self, stages: usize, connections: usize) {
    let interpreter = self.0.interpreter();
    for id in 0..stages {
      let stage = interpreter.stage(id);
      assert!(stage.is_finalized() && !stage.has_in_handler(0) && !stage.has_out_handler(0), "stage {id}");
    }
    for id in 0..connections {
      let connection = interpreter.connection(id);
      assert_eq!((connection.in_owner(), connection.out_owner()), (None, None), "connection {id}");
      assert!(!connection.has_any_payload(), "connection {id}");
    }
    let snapshot = interpreter.to_snapshot();
    assert_eq!(snapshot.stage_labels, vec!["<completed>"; stages]);
    assert_eq!(snapshot.connections.len(), connections);
    for (in_label, out_label, _) in snapshot.connections {
      assert_eq!((in_label.as_str(), out_label.as_str()), ("<completed>", "<completed>"));
    }
  }
}

fn balance() -> Balance<i32> {
  Balance::new(2, false).expect("two outputs")
}

fn merge() -> Merge<i32> {
  Merge::new(2, false).expect("two inputs")
}

fn broadcast<T>() -> Broadcast<T> {
  Broadcast::new(2, false).expect("two outputs")
}

/// `GraphStages.identity` on the given connections.
fn identity_logic(in_c: usize, out_c: usize) -> StageLogic {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let created =
    MapStage::new(|x: i32| x).create_logic_and_materialized_value(in_c, out_c, &CreateContext::new(&attributes, &env));
  created.expect("the stage is created").0
}

/// `source ~> identity ~> sink`, whose stages are 0, 1 and 2.
fn identity_between_probes() -> Running {
  let events = Arc::new(Mutex::new(Vec::new()));
  let source = GraphInterpreterSpecKit::upstream_probe("source", 0, events.clone());
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("sink", 1, events.clone());
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  Running(GraphInterpreterSpecKit::new(vec![source, identity_logic(0, 1), sink], connections, events))
}

/// `GraphInterpreterSpec.scala:33-46`.
#[test]
fn implement_identity() {
  let mut assembly = Assembly::new();
  let (identity, _) = Flow::from_function(|x: i32| x).graph().add_to(&mut assembly.graph).expect("the stage is added");
  let source = assembly.source("source", identity.inlet());
  let sink = assembly.sink(identity.outlet(), "sink");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source")]);
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink", 1)]);
}

/// `GraphInterpreterSpec.scala:48-65`, which connects the stages by hand.
#[test]
fn implement_chained_identity() {
  let mut s = identity_between_probes();
  s.expect_events(&[]);
  s.request_one(2);
  s.expect_events(&[request_one("source")]);
  s.on_next(0, 1);
  s.expect_events(&[on_next("sink", 1)]);
}

/// `GraphInterpreterSpec.scala:66-95`.
#[test]
fn implement_detacher_stage() {
  let mut assembly = Assembly::new();
  let detacher = assembly.add(Detacher::<i32>::new());
  let source = assembly.source("source", detacher.inlet());
  let sink = assembly.sink(detacher.outlet(), "sink");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source")]);
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink", 1), request_one("source")]);

  // The source waits.
  s.on_next(source, 2);
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[on_next("sink", 2), request_one("source")]);

  // The sink waits.
  s.request_one(sink);
  s.expect_events(&[]);
  s.on_next(source, 3);
  s.expect_events(&[on_next("sink", 3), request_one("source")]);
}

/// `GraphInterpreterSpec.scala:97-114`.
#[test]
fn implement_zip_operator() {
  let mut assembly = Assembly::new();
  let zip = assembly.add(Zip::<i32, &'static str>::new());
  let source1 = assembly.source("source1", zip.in0());
  let source2 = assembly.source("source2", zip.in1());
  let sink = assembly.sink(zip.out(), "sink");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source1"), request_one("source2")]);
  s.on_next(source1, 42);
  s.expect_events(&[]);
  s.on_next(source2, "Meaning of life");
  s.expect_events(&[on_next("sink", (42, "Meaning of life")), request_one("source1"), request_one("source2")]);
}

/// `GraphInterpreterSpec.scala:116-134`.
#[test]
fn implement_broadcast_operator() {
  let mut assembly = Assembly::new();
  let bcast = assembly.add(broadcast::<i32>());
  let source = assembly.source("source", bcast.inlet());
  let sink1 = assembly.sink(bcast.out(0), "sink1");
  let sink2 = assembly.sink(bcast.out(1), "sink2");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink1);
  s.expect_events(&[]);
  s.request_one(sink2);
  s.expect_events(&[request_one("source")]);
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink1", 1), on_next("sink2", 1)]);
}

/// `GraphInterpreterSpec.scala:136-160`.
#[test]
fn implement_broadcast_zip() {
  let mut assembly = Assembly::new();
  let zip = assembly.add(Zip::<i32, i32>::new());
  let bcast = assembly.add(broadcast::<i32>());
  let source = assembly.source("source", bcast.inlet());
  assembly.connect(bcast.out(0), zip.in0());
  assembly.connect(bcast.out(1), zip.in1());
  let sink = assembly.sink(zip.out(), "sink");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source")]);
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink", (1, 1)), request_one("source")]);
  s.request_one(sink);
  s.on_next(source, 2);
  s.expect_events(&[on_next("sink", (2, 2)), request_one("source")]);
}

/// `GraphInterpreterSpec.scala:162-192`.
#[test]
fn implement_zip_broadcast() {
  let mut assembly = Assembly::new();
  let bcast = assembly.add(broadcast::<(i32, i32)>());
  let zip = assembly.add(Zip::<i32, i32>::new());
  let source1 = assembly.source("source1", zip.in0());
  let source2 = assembly.source("source2", zip.in1());
  assembly.connect(zip.out(), bcast.inlet());
  let sink1 = assembly.sink(bcast.out(0), "sink1");
  let sink2 = assembly.sink(bcast.out(1), "sink2");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink1);
  s.expect_events(&[request_one("source1"), request_one("source2")]);
  s.request_one(sink2);
  s.on_next(source1, 1);
  s.expect_events(&[]);
  s.on_next(source2, 2);
  s.expect_events(&[
    on_next("sink1", (1, 2)),
    on_next("sink2", (1, 2)),
    request_one("source1"),
    request_one("source2"),
  ]);
}

/// `GraphInterpreterSpec.scala:194-227`.
#[test]
fn implement_merge_operator() {
  let mut assembly = Assembly::new();
  let merge = assembly.add(merge());
  let source1 = assembly.source("source1", merge.in_port(0));
  let source2 = assembly.source("source2", merge.in_port(1));
  let sink = assembly.sink(merge.outlet(), "sink");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source1"), request_one("source2")]);
  s.on_next(source1, 1);
  s.expect_events(&[on_next("sink", 1), request_one("source1")]);
  s.on_next(source2, 2);
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[on_next("sink", 2), request_one("source2")]);
  s.request_one(sink);
  s.expect_events(&[]);
  s.on_next(source2, 3);
  s.expect_events(&[on_next("sink", 3), request_one("source2")]);
  s.request_one(sink);
  s.expect_events(&[]);
  s.on_next(source1, 4);
  s.expect_events(&[on_next("sink", 4), request_one("source1")]);
}

/// `GraphInterpreterSpec.scala:229-249`.
#[test]
fn implement_balance_operator() {
  let mut assembly = Assembly::new();
  let balance = assembly.add(balance());
  let source = assembly.source("source", balance.inlet());
  let sink1 = assembly.sink(balance.out(0), "sink1");
  let sink2 = assembly.sink(balance.out(1), "sink2");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink1);
  s.expect_events(&[request_one("source")]);
  s.request_one(sink2);
  s.expect_events(&[]);
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink1", 1), request_one("source")]);
  s.on_next(source, 2);
  s.expect_events(&[on_next("sink2", 2)]);
}

/// `GraphInterpreterSpec.scala:251-278`.
#[test]
fn implement_non_divergent_cycle() {
  let mut assembly = Assembly::new();
  let merge = assembly.add(merge());
  let balance = assembly.add(balance());
  let source = assembly.source("source", merge.in_port(0));
  assembly.connect(merge.outlet(), balance.inlet());
  let sink = assembly.sink(balance.out(0), "sink");
  assembly.connect(balance.out(1), merge.in_port(1));
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source")]);
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink", 1), request_one("source")]);

  // The element enters the cycle and gets stuck, until the sink asks for it.
  s.on_next(source, 2);
  s.expect_events(&[request_one("source")]);
  s.request_one(sink);
  s.expect_events(&[on_next("sink", 2)]);
}

/// `GraphInterpreterSpec.scala:280-316`.
#[test]
fn implement_divergent_cycle() {
  let mut assembly = Assembly::new();
  let detacher = assembly.add(Detacher::<i32>::new());
  let balance = assembly.add(balance());
  let merge = assembly.add(merge());
  let source = assembly.source("source", merge.in_port(0));
  assembly.connect(merge.outlet(), balance.inlet());
  let sink = assembly.sink(balance.out(0), "sink");
  assembly.connect(balance.out(1), detacher.inlet());
  assembly.connect(detacher.outlet(), merge.in_port(1));
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source")]);
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink", 1), request_one("source")]);

  // The element spins in the cycle until the event limit suspends the interpreter.
  s.0.push_upstream(source, 2, 1000);
  s.expect_events(&[request_one("source")]);
  assert!(s.0.interpreter().is_suspended());

  // The events and the balance are fair, so the element leaves the cycle once the sink asks for it.
  s.request_one(sink);
  s.expect_events(&[on_next("sink", 2)]);
  assert!(!s.0.interpreter().is_suspended());
}

/// `GraphInterpreterSpec.scala:318-368`
#[test]
fn release_all_stage_references_when_finishing_an_active_interpreter() {
  let mut s = identity_between_probes();
  s.expect_events(&[]);
  s.request_one(2);
  s.expect_events(&[request_one("source")]);

  // An element stays queued, so `finish` has to release the payload of a connection as well.
  s.0.push_upstream(0, 1_i32, 0);
  assert!(s.0.interpreter().is_suspended());
  s.expect_events(&[]);
  assert!((0..2).any(|id| s.0.interpreter().connection(id).has_any_payload()));
  s.expect_no_stage_released();

  s.0.interpreter_mut().finish();
  assert!(s.0.interpreter().is_finished());
  assert!(!s.0.interpreter().is_completed());
  assert_eq!(s.0.interpreter().active_stage(), None);
  s.expect_released(3, 2);
}

/// `GraphInterpreterSpec.scala:370-385` breaks the id under which a connection looks its stages up. A connection has
/// no such id here: it holds its stage ids itself, so these connections have none and one that no stage has.
#[test]
fn snapshot_connections_whose_stage_ids_cannot_be_resolved() {
  for owner in [None, Some((3, 0))] {
    let events = Arc::new(Mutex::new(Vec::new()));
    let source = GraphInterpreterSpecKit::upstream_probe("source", 0, events.clone());
    let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("sink", 1, events.clone());
    let connections = vec![Connection::new(owner, owner), Connection::new(Some((1, 0)), Some((2, 0)))];
    let kit = GraphInterpreterSpecKit::new(vec![source, identity_logic(0, 1), sink], connections, events);

    let snapshot = kit.interpreter().to_snapshot();
    let labels: Vec<(&str, &str)> = snapshot.connections.iter().map(|(i, o, _)| (i.as_str(), o.as_str())).collect();
    assert_eq!(labels, [("<completed>", "<completed>"), ("sink", "map")]);
  }
}

/// `GraphInterpreterSpec.scala:387-429`.
#[test]
fn release_references_after_cascading_stage_completion() {
  let mut assembly = Assembly::new();
  let detacher = assembly.add(Detacher::<i32>::new());
  let (identity, _) = Flow::from_function(|x: i32| x).graph().add_to(&mut assembly.graph).expect("the stage is added");
  let source = assembly.source("source", detacher.inlet());
  assembly.connect(detacher.outlet(), identity.inlet());
  let sink = assembly.sink(identity.outlet(), "sink");
  let mut s = assembly.init();
  s.expect_events(&[]);
  s.request_one(sink);
  s.expect_events(&[request_one("source")]);
  s.expect_no_stage_released();
  s.on_next(source, 1);
  s.expect_events(&[on_next("sink", 1), request_one("source")]);

  // The stages end one after the other, without `finish`.
  s.0.complete_upstream(source, LIMIT);
  s.expect_events(&[InterpreterTestEvent::OnComplete("sink".into())]);
  assert!(s.0.interpreter().is_completed());
  s.expect_released(4, 3);
  let connections = s.0.interpreter().to_snapshot().connections;
  assert!(connections.iter().all(|(_, _, state)| *state == ConnectionSnapshotState::Closed));
}

#[test]
fn suspend_and_resume_on_event_limit() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src = GraphInterpreterSpecKit::upstream_probe("source", 0, events.clone());
  let id0 = identity_logic(0, 1);
  let id1 = identity_logic(1, 2);
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("sink", 2, events.clone());

  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src, id0, id1, sink],
    vec![
      Connection::new(Some((0, 0)), Some((1, 0))),
      Connection::new(Some((1, 0)), Some((2, 0))),
      Connection::new(Some((2, 0)), Some((3, 0))),
    ],
    events,
  )
  .with_chase_limit(0);
  kit.init();

  kit.request_downstream(3, 1);
  assert!(kit.interpreter().is_suspended());
  kit.step_all();
  assert!(!kit.interpreter().is_suspended());
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("source"))]);
}

#[test]
fn enforce_fuzzing_zero_chase_and_reject_init_after_finish() {
  let pre_starts = Arc::new(AtomicUsize::new(0));
  let mut s0 = StageLogic::new(vec![], vec![0]);
  let ps = pre_starts.clone();
  s0.set_pre_start(move |_| {
    ps.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  let s1 = StageLogic::new(vec![0], vec![]);
  let mut finished_early = GraphInterpreter::new(vec![s0, s1], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  finished_early.finish();
  finished_early.init();
  assert_eq!(pre_starts.load(Ordering::SeqCst), 0);
  assert!(finished_early.is_finished());
  assert!(!finished_early.is_completed());

  // Two-stage Identity chain with execute(2):
  // - Without fuzzing (chase_limit=16), chasing reaches upstream within execute(2).
  // - With fuzzing + with_chase_limit(16), chase is forced to 0 so final pull stays queued.
  let make_chain = |fuzz: bool| {
    let events = Arc::new(Mutex::new(Vec::new()));
    let src = GraphInterpreterSpecKit::upstream_probe("u0", 0, events.clone());
    let id0 = identity_logic(0, 1);
    let id1 = identity_logic(1, 2);
    let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 2, events.clone());
    let mut interp = GraphInterpreter::new(
      vec![src, id0, id1, sink],
      vec![
        Connection::new(Some((0, 0)), Some((1, 0))),
        Connection::new(Some((1, 0)), Some((2, 0))),
        Connection::new(Some((2, 0)), Some((3, 0))),
      ],
    );
    interp = if fuzz { interp.with_fuzzing_seed(7).with_chase_limit(16) } else { interp.with_chase_limit(16) };
    interp.init();
    interp.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
    (interp, events)
  };
  let (mut normal, normal_events) = make_chain(false);
  normal.execute(2);
  assert!(!normal.is_suspended());
  assert_eq!(*normal_events.lock().unwrap(), vec![InterpreterTestEvent::RequestOne(String::from("u0"))]);

  let (mut fuzzed, fuzzed_events) = make_chain(true);
  assert_eq!(fuzzed.execute(2), 2);
  assert!(fuzzed.is_suspended());
  assert!(fuzzed_events.lock().unwrap().is_empty());
}

struct SelfLoopPullThenCompleteIn(Arc<AtomicUsize>);
impl InHandler for SelfLoopPullThenCompleteIn {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SelfLoopTriggerIn;
impl InHandler for SelfLoopTriggerIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _ = cx.grab::<i32>(InletId::new(0))?;
    cx.pull(InletId::new(1)).map_err(|_| StreamError::from_message("pull loop failed"))?;
    cx.complete(OutletId::new(0));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn reclaim_chased_pull_on_close_and_isolate_panicking_push_hook() {
  let finished_hits = Arc::new(AtomicUsize::new(0));
  let src = StageLogic::new(vec![], vec![0]);
  let mut stage = StageLogic::new(vec![0, 1], vec![1]);
  stage.set_in_handler(0, Box::new(SelfLoopTriggerIn));
  stage.set_in_handler(1, Box::new(SelfLoopPullThenCompleteIn(finished_hits.clone())));
  let mut interp = GraphInterpreter::new(
    vec![src, stage],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((1, 1)))],
  );
  interp.set_push_instrumentation_hook(|_| panic!("hook-boom"));
  interp.init();
  interp.with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  interp.execute(4);
  interp.with_stage_context(0, |cx| cx.push(OutletId::new(0), 1_i32)).unwrap().unwrap();
  interp.execute(8);
  assert_eq!(finished_hits.load(Ordering::SeqCst), 1);
}

struct LazyRepeatOut;
impl OutHandler for LazyRepeatOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.emit_multiple(OutletId::new(0), iter::repeat(5_i32)).map_err(|_| StreamError::from_message("emit failed"))
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn consume_emit_multiple_lazily_and_release_custom_decider_on_finish() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::new(AtomicUsize::new(1));
  let weak_captured = Arc::downgrade(&captured);
  let mut src = StageLogic::new(vec![], vec![0]);
  let decider_ref = captured.clone();
  let stopping = SupervisionDecider::stopping();
  src.set_supervision_decider(SupervisionDecider::new(move |err| {
    let _ = decider_ref.load(Ordering::SeqCst);
    stopping.decide(err)
  }));
  drop(captured);
  src.set_out_handler(0, Box::new(LazyRepeatOut));
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 0, events.clone());
  let mut kit =
    GraphInterpreterSpecKit::uninitialized(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))], events);
  kit.init();
  kit.request_downstream(1, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("d0"), String::from("5"))]);
  kit.clear_events();
  kit.request_downstream(1, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("d0"), String::from("5"))]);

  assert!(weak_captured.upgrade().is_some());
  kit.interpreter_mut().finish();
  assert!(weak_captured.upgrade().is_none());

  // Immediate complete_now must update emitting_state.out_closed so subsequent fail keeps
  // out_failed=false.
  let s_out = StageLogic::new(vec![], vec![0]);
  let s_in = StageLogic::new(vec![0], vec![]);
  let mut imm = GraphInterpreter::new(vec![s_out, s_in], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  imm.init();
  imm.with_stage_context(0, |cx| {
    cx.complete(OutletId::new(0));
    cx.fail(OutletId::new(0), StreamError::from_message("after-complete"));
  });
  assert!(imm.stage(0).emitting_state(0).out_closed);
  assert!(!imm.stage(0).emitting_state(0).out_failed);

  // Interleaved emit_multiple([1, 2, 3]) + emit(4) + complete_stage() must preserve FIFO 1, 2, 3, 4.
  struct InterleavedEmitOut;
  impl OutHandler for InterleavedEmitOut {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.emit_multiple(OutletId::new(0), vec![1_i32, 2, 3]).map_err(|_| StreamError::from_message("emit_m failed"))?;
      cx.emit(OutletId::new(0), 4_i32).map_err(|_| StreamError::from_message("emit failed"))?;
      cx.complete_stage();
      Ok(())
    }

    fn on_downstream_finish(
      &mut self,
      _cx: &mut StageContext<'_>,
      _cause: Option<StreamError>,
    ) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let fifo_events = Arc::new(Mutex::new(Vec::new()));
  let mut fifo_src = StageLogic::new(vec![], vec![0]);
  fifo_src.set_out_handler(0, Box::new(InterleavedEmitOut));
  let fifo_sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 0, fifo_events.clone());
  let mut fifo_kit = GraphInterpreterSpecKit::uninitialized(
    vec![fifo_src, fifo_sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0)))],
    fifo_events,
  );
  fifo_kit.init();
  for expected in ["1", "2", "3", "4"] {
    fifo_kit.clear_events();
    fifo_kit.request_downstream(1, 16);
    let evs = fifo_kit.last_events();
    assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("d0"), String::from(expected))));
    if expected == "4" {
      assert!(evs.contains(&InterpreterTestEvent::OnComplete(String::from("d0"))));
    }
  }

  // Panicking lazy iterator during flush must be caught by run_stage_action as stage failure.
  struct PanicAfterTwo(u8);
  impl Iterator for PanicAfterTwo {
    type Item = i32;
    fn next(&mut self) -> Option<i32> {
      self.0 += 1;
      if self.0 <= 2 {
        Some(i32::from(self.0))
      } else {
        panic!("lazy-iter-boom")
      }
    }
  }
  struct PanickingLazyOut;
  impl OutHandler for PanickingLazyOut {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.emit_multiple(OutletId::new(0), PanicAfterTwo(0)).map_err(|_| StreamError::from_message("emit failed"))
    }

    fn on_downstream_finish(
      &mut self,
      _cx: &mut StageContext<'_>,
      _cause: Option<StreamError>,
    ) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let panic_events = Arc::new(Mutex::new(Vec::new()));
  let mut panic_src = StageLogic::new(vec![], vec![0]);
  panic_src.set_out_handler(0, Box::new(PanickingLazyOut));
  let panic_sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 0, panic_events.clone());
  let mut panic_kit = GraphInterpreterSpecKit::uninitialized(
    vec![panic_src, panic_sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0)))],
    panic_events,
  );
  panic_kit.init();
  panic_kit.request_downstream(1, 16);
  panic_kit.clear_events();
  panic_kit.request_downstream(1, 16);
  assert!(panic_kit.last_events().iter().any(|e| matches!(e, InterpreterTestEvent::OnError(p, _) if p == "d0")));
}
