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

//! Port of `stream-tests/.../impl/TraversalBuilderSpec.scala` (#1888).
//!
//! Pekko adds modules to a `CompositeTraversalBuilder` and wires their ports. Here [`Composite`] does
//! the same with [`GraphDsl`], in the same order.

use std::{
  mem,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, NameAttribute},
  dsl::{RunnableGraph, Source},
  error::StreamError,
  graph_ops::{ClosedGraph, GraphDsl, GraphFragment, GraphStage, Mat, StageRef},
  operators::value_presented::{EmptySource, FailedSource, IterableSource, SingleSource, ValuePresentedSource},
  shape::{FlowShape, Inlet, Outlet, Shape, UniformFanOutShape},
  stage::{CreateContext, StageLogic},
  traversal::{IslandTag, Keep, MatValue, NotUsed, TraversalBuilder, TraversalBuilderError, TraversalStep},
};

use crate::support::{idle_logic, idle_stage, started_system, started_system_with_dispatchers};

/// The element type of every port (`Any` in `TraversalTestUtils.scala`).
type Element = u8;
type TestSource = GraphFragment<Outlet<Element>, &'static str>;
type TestSink = GraphFragment<Inlet<Element>, &'static str>;
type TestFlow = GraphFragment<FlowShape<Element, Element>, &'static str>;
type TestFanOut = GraphFragment<UniformFanOutShape<Element>, &'static str>;

/// `TraversalTestUtils.scala:96-100`.
const TEST_DEFAULT_ISLAND: IslandTag = IslandTag::new("TestDefaultIsland");
const TEST_ISLAND_1: IslandTag = IslandTag::new("TestIsland1");
const TEST_ISLAND_2: IslandTag = IslandTag::new("TestIsland2");

/// What one module got when the materializer created it.
struct Visit {
  module: &'static str,
  inlets: Vec<usize>,
  outlets: Vec<usize>,
  names: Vec<String>,
}

type Visits = Arc<Mutex<Vec<Visit>>>;

/// A module that records its connections and its attributes (`TraversalTestUtils.scala:23-50`).
struct TestModule<S> {
  module: &'static str,
  name: &'static str,
  ports: (usize, usize),
  shape: fn(usize) -> S,
  visits: Visits,
}

impl<S: 'static> GraphStage for TestModule<S> {
  type Shape = S;
  type Mat = &'static str;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name(self.name)
  }

  fn inlet_count(&self) -> usize {
    self.ports.0
  }

  fn outlet_count(&self) -> usize {
    self.ports.1
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, &'static str), StreamError> {
    let names = cx.inherited().filtered::<NameAttribute>();
    self.visits.lock().unwrap().push(Visit {
      module: self.module,
      inlets: in_connections.clone(),
      outlets: out_connections.clone(),
      names: names.into_iter().rev().map(|name| name.name().to_owned()).collect(),
    });
    Ok((idle_logic(in_connections, out_connections), self.module))
  }
}

/// The modules of one test, which share the record of their materialization.
#[derive(Default)]
struct Modules {
  visits: Visits,
}

impl Modules {
  fn module<S: Shape + 'static>(
    &self,
    module: &'static str,
    name: &'static str,
    ports: (usize, usize),
    shape: fn(usize) -> S,
  ) -> GraphFragment<S, &'static str> {
    GraphFragment::from_stage(TestModule { module, name, ports, shape, visits: self.visits.clone() })
  }

  fn source(&self) -> TestSource {
    self.module("TestSource", "testSource", (0, 1), |stage| Outlet::new(stage, 0))
  }

  fn sink(&self) -> TestSink {
    self.module("TestSink", "testSink", (1, 0), |stage| Inlet::new(stage, 0))
  }

  /// A second sink, whose port the assertions can tell from the port of [`Self::sink`].
  fn sink2(&self) -> TestSink {
    self.module("TestSink2", "testSink", (1, 0), |stage| Inlet::new(stage, 0))
  }

  fn flow1(&self) -> TestFlow {
    self.module("TestFlow1", "testFlow1", (1, 1), flow_shape)
  }

  fn flow2(&self) -> TestFlow {
    self.module("TestFlow2", "testFlow2", (1, 1), flow_shape)
  }

  fn fan_out(&self) -> TestFanOut {
    self.module("TestFanOut2", "testFanOut2", (1, 2), |stage| {
      UniformFanOutShape::new(Inlet::new(stage, 0), vec![Outlet::new(stage, 0), Outlet::new(stage, 1)])
    })
  }

  /// Runs `graph` and puts every port into the slot of its connection
  /// (`TraversalTestUtils.scala:107-197`).
  fn materialize<M: Send + 'static>(&self, graph: &RunnableGraph<M>) -> MaterializationResult<M> {
    let (_system, materializer) = started_system("TraversalBuilderSpec");
    let mat_value = graph.run(&materializer).expect("the graph materializes");
    let visits = mem::take(&mut *self.visits.lock().unwrap());
    let connections = visits.iter().map(|visit| visit.inlets.len()).sum();
    let mut inlets = vec![String::new(); connections];
    let mut outlets = vec![String::new(); connections];
    for visit in &visits {
      for (port, &slot) in visit.inlets.iter().enumerate() {
        inlets[slot] = format!("{}.in{port}", visit.module);
      }
      for (port, &slot) in visit.outlets.iter().enumerate() {
        outlets[slot] = format!("{}.out{port}", visit.module);
      }
    }
    let attributes = visits.into_iter().map(|visit| (visit.module, visit.names)).collect();
    MaterializationResult { outlets, inlets, mat_value, attributes }
  }
}

/// The outcome of one materialization (`TraversalTestUtils.scala:84-95`).
struct MaterializationResult<M> {
  outlets: Vec<String>,
  inlets: Vec<String>,
  mat_value: M,
  /// Each module with the names it inherits, the outermost first, in the order of the visit.
  attributes: Vec<(&'static str, Vec<String>)>,
}

impl<M> MaterializationResult<M> {
  /// Asserts the number of connections, and the outlet and the inlet in every slot.
  fn assert_slots(&self, expected: &[(&str, &str)]) {
    let slots: Vec<(&str, &str)> =
      self.outlets.iter().zip(&self.inlets).map(|(outlet, inlet)| (outlet.as_str(), inlet.as_str())).collect();
    assert_eq!(slots, expected);
  }

  /// Asserts the names that every module inherits, in the order of the visit.
  fn assert_attributes(&self, expected: &[(&str, &[&str])]) {
    let assigned: Vec<(&str, Vec<&str>)> =
      self.attributes.iter().map(|(module, names)| (*module, names.iter().map(String::as_str).collect())).collect();
    let expected: Vec<(&str, Vec<&str>)> = expected.iter().map(|(module, names)| (*module, names.to_vec())).collect();
    assert_eq!(assigned, expected);
  }
}

/// Adds and wires modules in the order of the calls (`CompositeTraversalBuilder`,
/// `TraversalBuilder.scala:1244-1425`).
struct Composite<M> {
  dsl: GraphDsl,
  value: Mat<M>,
}

impl Composite<NotUsed> {
  /// `TraversalBuilder.empty()`.
  fn empty() -> Self {
    let mut dsl = GraphDsl::new();
    let value = dsl.not_used();
    Self { dsl, value }
  }
}

impl<M: Send + 'static> Composite<M> {
  /// Starts with the builder of `graph`, as `graph.traversalBuilder.add(..)` does.
  fn of<S: Shape>(graph: &GraphFragment<S, M>) -> (Self, S) {
    let mut dsl = GraphDsl::new();
    let (shape, value) = graph.add_to(&mut dsl).expect("the first module is added");
    (Self { dsl, value }, shape)
  }

  /// `add(submodule, shape, combineMat)`. The returned shape has the ports of `graph` in this builder.
  fn add<S: Shape, N: Send + 'static, R: Send + 'static>(
    mut self,
    graph: &GraphFragment<S, N>,
    combine: impl Fn(M, N) -> R + Send + Sync + 'static,
  ) -> (Composite<R>, S) {
    let (shape, right) = graph.add_to(&mut self.dsl).expect("the module is added");
    let value = self.dsl.combine(self.value, right, combine).expect("both values belong to this builder");
    (Composite { dsl: self.dsl, value }, shape)
  }

  /// `wire(out, in)`.
  fn wire(mut self, outlet: Outlet<Element>, inlet: Inlet<Element>) -> Self {
    self.dsl.connect(outlet, inlet).expect("both ports are unwired");
    self
  }

  /// `transformMat(f)`.
  fn transform_mat<R: Send + 'static>(mut self, f: impl Fn(M) -> R + Send + Sync + 'static) -> Composite<R> {
    let value = self.dsl.map(self.value, f).expect("the value belongs to this builder");
    Composite { dsl: self.dsl, value }
  }

  /// `isUnwired(out)`.
  fn is_unwired(&self, outlet: Outlet<Element>) -> bool {
    !self.dsl.is_outlet_wired(outlet)
  }

  /// The builder as a submodule with the open ports `shape`.
  fn nested<S: Shape>(self, shape: S) -> GraphFragment<S, M> {
    GraphFragment::from_partial(self.dsl.build_partial(shape, self.value).expect("only the ports of shape are open"))
  }

  /// The builder with every port wired.
  fn closed(self) -> RunnableGraph<M> {
    RunnableGraph::from_graph(self.closed_graph())
  }

  /// The graph of [`Self::closed`].
  fn closed_graph(self) -> ClosedGraph<M> {
    self.dsl.build(self.value).expect("every port is wired")
  }
}

fn flow_shape(stage: usize) -> FlowShape<Element, Element> {
  FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0))
}

fn name(name: &str) -> Attributes {
  Attributes::name(name)
}

/// `graph` behind ports of its own that are mapped to the ports of `graph` (`mappedTo`).
fn remapped<S: Shape, M: Send + 'static>(graph: &GraphFragment<S, M>) -> GraphFragment<S, M> {
  let (builder, shape) = Composite::of(graph);
  builder.nested(shape)
}

/// `flow1` wired to `flow2`, with the inlet of the first and the outlet of the second open.
fn nested_flows(m: &Modules) -> TestFlow {
  let (b, flow1) = Composite::of(&m.flow1());
  let (b, flow2) = b.add(&m.flow2(), Keep::left);
  b.wire(flow1.outlet(), flow2.inlet()).nested(FlowShape::new(flow1.inlet(), flow2.outlet()))
}

/// `source`, `flow` and `sink` wired in a row, with their values combined by `first` and `second`.
fn chain<F, A, B>(
  m: &Modules,
  flow: &GraphFragment<FlowShape<Element, Element>, F>,
  first: impl Fn(&'static str, F) -> A + Send + Sync + 'static,
  second: impl Fn(A, &'static str) -> B + Send + Sync + 'static,
) -> Composite<B>
where
  F: Send + 'static,
  A: Send + 'static,
  B: Send + 'static,
{
  let (b, source) = Composite::of(&m.source());
  let (b, flow) = b.add(flow, first);
  let (b, sink) = b.add(&m.sink(), second);
  b.wire(source, flow.inlet()).wire(flow.outlet(), sink)
}

/// `source` wired to `sink`, with their values combined by `combine`.
fn pair<R: Send + 'static>(
  m: &Modules,
  combine: impl Fn(&'static str, &'static str) -> R + Send + Sync + 'static,
) -> Composite<R> {
  let (b, source) = Composite::of(&m.source());
  let (b, sink) = b.add(&m.sink(), combine);
  b.wire(source, sink)
}

/// `TraversalBuilderSpec.scala:39-49`.
#[test]
fn work_with_a_single_source_and_sink() {
  let m = Modules::default();
  let graph = pair(&m, Keep::left).closed();
  m.materialize(&graph).assert_slots(&[("TestSource.out0", "TestSink.in0")]);
}

/// `TraversalBuilderSpec.scala:51-63`.
#[test]
fn work_with_a_nested_source_and_sink() {
  let m = Modules::default();
  let (nested, source) = Composite::empty().add(&m.source(), Keep::left);
  let (b, sink) = Composite::of(&m.sink());
  let (b, source) = b.add(&nested.nested(source), Keep::left);
  let graph = b.wire(source, sink).closed();
  m.materialize(&graph).assert_slots(&[("TestSource.out0", "TestSink.in0")]);
}

/// `TraversalBuilderSpec.scala:65-77`.
#[test]
fn work_with_a_remapped_source_and_sink() {
  let m = Modules::default();
  let (b, sink) = Composite::of(&m.sink());
  let (b, source) = b.add(&remapped(&m.source()), Keep::left);
  let graph = b.wire(source, sink).closed();
  m.materialize(&graph).assert_slots(&[("TestSource.out0", "TestSink.in0")]);
}

/// `TraversalBuilderSpec.scala:79-97`.
#[test]
fn work_with_two_flows() {
  let m = Modules::default();
  let (b, source) = Composite::of(&m.source());
  let (b, flow1) = b.add(&m.flow1(), Keep::left);
  let (b, flow2) = b.add(&m.flow2(), Keep::left);
  let (b, sink) = b.add(&m.sink(), Keep::left);
  let graph = b.wire(source, flow1.inlet()).wire(flow1.outlet(), flow2.inlet()).wire(flow2.outlet(), sink).closed();
  m.materialize(&graph).assert_slots(&[
    ("TestSource.out0", "TestFlow1.in0"),
    ("TestFlow1.out0", "TestFlow2.in0"),
    ("TestFlow2.out0", "TestSink.in0"),
  ]);
}

/// `TraversalBuilderSpec.scala:99-117`.
#[test]
fn work_with_two_flows_wired_in_opposite_order() {
  let m = Modules::default();
  let (b, source) = Composite::of(&m.source());
  let (b, flow1) = b.add(&m.flow1(), Keep::left);
  let (b, flow2) = b.add(&m.flow2(), Keep::left);
  let (b, sink) = b.add(&m.sink(), Keep::left);
  let graph = b.wire(flow2.outlet(), sink).wire(flow1.outlet(), flow2.inlet()).wire(source, flow1.inlet()).closed();
  m.materialize(&graph).assert_slots(&[
    ("TestSource.out0", "TestFlow1.in0"),
    ("TestFlow1.out0", "TestFlow2.in0"),
    ("TestFlow2.out0", "TestSink.in0"),
  ]);
}

/// `TraversalBuilderSpec.scala:119-137`.
#[test]
fn work_with_two_flows_wired_in_an_irregular_order() {
  let m = Modules::default();
  let (b, source) = Composite::of(&m.source());
  let (b, sink) = b.add(&m.sink(), Keep::left);
  let (b, flow2) = b.add(&m.flow2(), Keep::left);
  let (b, flow1) = b.wire(flow2.outlet(), sink).add(&m.flow1(), Keep::left);
  let graph = b.wire(source, flow1.inlet()).wire(flow1.outlet(), flow2.inlet()).closed();
  m.materialize(&graph).assert_slots(&[
    ("TestFlow2.out0", "TestSink.in0"),
    ("TestFlow1.out0", "TestFlow2.in0"),
    ("TestSource.out0", "TestFlow1.in0"),
  ]);
}

/// `TraversalBuilderSpec.scala:139-159`.
#[test]
fn work_with_a_flow_wired_to_its_imported_self() {
  let m = Modules::default();
  let flow = m.flow1();
  let (b, source) = Composite::of(&m.source());
  let (b, flow1) = b.add(&flow, Keep::left);
  let (b, imported) = b.add(&flow, Keep::left);
  let (b, sink) = b.add(&m.sink(), Keep::left);
  let graph =
    b.wire(source, flow1.inlet()).wire(flow1.outlet(), imported.inlet()).wire(imported.outlet(), sink).closed();
  m.materialize(&graph).assert_slots(&[
    ("TestSource.out0", "TestFlow1.in0"),
    ("TestFlow1.out0", "TestFlow1.in0"),
    ("TestFlow1.out0", "TestSink.in0"),
  ]);
}

/// `TraversalBuilderSpec.scala:161-182`.
#[test]
fn work_with_a_nested_flow_chain() {
  let m = Modules::default();
  let graph = chain(&m, &nested_flows(&m), Keep::left, Keep::left).closed();
  m.materialize(&graph).assert_slots(&[
    ("TestSource.out0", "TestFlow1.in0"),
    ("TestFlow1.out0", "TestFlow2.in0"),
    ("TestFlow2.out0", "TestSink.in0"),
  ]);
}

/// `TraversalBuilderSpec.scala:184-207`.
#[test]
fn work_with_a_nested_flow_chain_imported() {
  let m = Modules::default();
  let imported = remapped(&nested_flows(&m));
  let graph = chain(&m, &imported, Keep::left, Keep::left).closed();
  m.materialize(&graph).assert_slots(&[
    ("TestSource.out0", "TestFlow1.in0"),
    ("TestFlow1.out0", "TestFlow2.in0"),
    ("TestFlow2.out0", "TestSink.in0"),
  ]);
}

/// `TraversalBuilderSpec.scala:209-217`.
#[test]
fn work_with_a_flow_wired_to_self() {
  let m = Modules::default();
  let (b, flow1) = Composite::of(&m.flow1());
  let graph = b.wire(flow1.outlet(), flow1.inlet()).closed();
  m.materialize(&graph).assert_slots(&[("TestFlow1.out0", "TestFlow1.in0")]);
}

/// `TraversalBuilderSpec.scala:219-227`.
#[test]
fn properly_materialize_empty_builder() {
  let m = Modules::default();
  let result = m.materialize(&Composite::empty().closed());
  result.assert_slots(&[]);
  assert_eq!(result.mat_value, NotUsed);
}

/// `TraversalBuilderSpec.scala:229-236`.
#[test]
fn properly_propagate_materialized_value_with_keep_left() {
  let m = Modules::default();
  let graph = pair(&m, Keep::left).closed();
  assert_eq!(m.materialize(&graph).mat_value, "TestSource");
}

/// `TraversalBuilderSpec.scala:238-250`.
#[test]
fn keep_mapped_materialized_value_of_empty_builder() {
  let m = Modules::default();
  let b = Composite::empty().transform_mat(|_| "NOTUSED");
  let (b, source) = b.add(&m.source(), Keep::left);
  let (b, sink) = b.add(&m.sink(), Keep::left);
  let graph = b.wire(source, sink).closed();
  assert_eq!(m.materialize(&graph).mat_value, "NOTUSED");
}

/// `TraversalBuilderSpec.scala:252-259`.
#[test]
fn properly_propagate_materialized_value_with_keep_right() {
  let m = Modules::default();
  let graph = pair(&m, Keep::right).closed();
  assert_eq!(m.materialize(&graph).mat_value, "TestSink");
}

/// `TraversalBuilderSpec.scala:261-268`.
#[test]
fn properly_propagate_materialized_value_with_keep_both() {
  let m = Modules::default();
  let graph = pair(&m, Keep::both).closed();
  assert_eq!(m.materialize(&graph).mat_value, ("TestSource", "TestSink"));
}

/// `TraversalBuilderSpec.scala:270-280`.
#[test]
fn properly_propagate_materialized_value_with_keep_left_with_flow_in_middle() {
  let m = Modules::default();
  let graph = chain(&m, &m.flow1(), Keep::left, Keep::left).closed();
  assert_eq!(m.materialize(&graph).mat_value, "TestSource");
}

/// `TraversalBuilderSpec.scala:282-292`.
#[test]
fn properly_propagate_materialized_value_with_keep_right_with_flow_in_middle_1() {
  let m = Modules::default();
  let graph = chain(&m, &m.flow1(), Keep::right, Keep::left).closed();
  assert_eq!(m.materialize(&graph).mat_value, "TestFlow1");
}

/// `TraversalBuilderSpec.scala:294-304`.
#[test]
fn properly_propagate_materialized_value_with_keep_right_with_flow_in_middle_2() {
  let m = Modules::default();
  let graph = chain(&m, &m.flow1(), Keep::left, Keep::right).closed();
  assert_eq!(m.materialize(&graph).mat_value, "TestSink");
}

/// `TraversalBuilderSpec.scala:306-316`.
#[test]
fn properly_propagate_materialized_value_with_keep_both_with_flow_in_middle_1() {
  let m = Modules::default();
  let graph = chain(&m, &m.flow1(), Keep::both, Keep::left).closed();
  assert_eq!(m.materialize(&graph).mat_value, ("TestSource", "TestFlow1"));
}

/// `TraversalBuilderSpec.scala:318-328`.
#[test]
fn properly_propagate_materialized_value_with_keep_both_with_flow_in_middle_2() {
  let m = Modules::default();
  let graph = chain(&m, &m.flow1(), Keep::both, Keep::both).closed();
  assert_eq!(m.materialize(&graph).mat_value, (("TestSource", "TestFlow1"), "TestSink"));
}

/// `TraversalBuilderSpec.scala:330-341`.
#[test]
fn properly_map_materialized_value() {
  let m = Modules::default();
  let b = chain(&m, &m.flow1(), Keep::right, Keep::left);
  let graph = b.transform_mat(|value| format!("MAPPED: {value}")).closed();
  assert_eq!(m.materialize(&graph).mat_value, "MAPPED: TestFlow1");
}

/// `TraversalBuilderSpec.scala:343-357`.
#[test]
fn properly_map_materialized_value_nested() {
  let m = Modules::default();
  let flow = m.flow1().map_materialized_value(|value| format!("M1: {value}"));
  let b = chain(&m, &flow, Keep::right, Keep::left);
  let graph = b.transform_mat(|value| format!("M2: {value}")).closed();
  assert_eq!(m.materialize(&graph).mat_value, "M2: M1: TestFlow1");
}

/// `TraversalBuilderSpec.scala:359-371`.
#[test]
fn properly_set_attributes_for_whole_chain() {
  let m = Modules::default();
  let graph = pair(&m, Keep::left).closed().with_attributes(name("test"));
  m.materialize(&graph)
    .assert_attributes(&[("TestSource", &["test", "testSource"]), ("TestSink", &["test", "testSink"])]);
}

/// `TraversalBuilderSpec.scala:373-393`.
#[test]
fn overwrite_last_attributes_until_embedded_in_other_builder() {
  let m = Modules::default();
  let (b, source) = Composite::of(&m.source());
  let (b, sink) = b.add(&m.sink().with_attributes(name("testSinkB")), Keep::left);
  let inner = b.wire(source, sink).nested(()).with_attributes(name("test")).with_attributes(name("test2"));
  let (b, ()) = Composite::empty().add(&inner, Keep::left);
  let graph = b.closed().with_attributes(name("outer")).with_attributes(name("outer2"));
  m.materialize(&graph).assert_attributes(&[
    ("TestSource", &["outer2", "test2", "testSource"]),
    ("TestSink", &["outer2", "test2", "testSinkB"]),
  ]);
}

/// `TraversalBuilderSpec.scala:395-413`.
#[test]
fn propagate_attributes_to_embedded_flow() {
  let m = Modules::default();
  let flow = m.flow1().with_attributes(name("flow"));
  let graph = chain(&m, &flow, Keep::left, Keep::left).closed().with_attributes(name("test"));
  m.materialize(&graph).assert_attributes(&[
    ("TestSource", &["test", "testSource"]),
    ("TestFlow1", &["test", "flow"]),
    ("TestSink", &["test", "testSink"]),
  ]);
}

/// Every module with its tag and the attributes of its island (`islandAssignments`,
/// `TraversalTestUtils.scala:84-95`).
type IslandAssignments = Vec<(&'static str, Vec<String>, IslandTag)>;

/// Walks the traversal of `graph`, whose modules are `modules` in the order of the visit
/// (`TraversalTestUtils.scala:107-197`).
fn island_assignments<M: Send + 'static>(graph: &ClosedGraph<M>, modules: &[&'static str]) -> IslandAssignments {
  let mut modules = modules.iter();
  let mut attributes = vec![graph.attributes().clone()];
  let mut islands = vec![(Attributes::none(), TEST_DEFAULT_ISLAND)];
  let mut assignments = Vec::new();
  for step in graph.traversal().steps() {
    match step {
      | TraversalStep::PushAttributes(own) => attributes.push(attributes[attributes.len() - 1].and(own)),
      | TraversalStep::PopAttributes => drop(attributes.pop()),
      | TraversalStep::EnterIsland(tag) => islands.push((attributes[attributes.len() - 1].clone(), *tag)),
      | TraversalStep::ExitIsland => drop(islands.pop()),
      | TraversalStep::MaterializeAtomic { .. } => {
        let (island, tag) = &islands[islands.len() - 1];
        let names = island.filtered::<NameAttribute>().into_iter().rev().map(|name| name.name().to_owned());
        assignments.push((*modules.next().expect("a name for every module"), names.collect(), *tag));
      },
      | _ => {},
    }
  }
  assert_eq!(modules.next(), None, "every module is visited");
  assignments
}

/// The islands of `source`, `flow` and `sink` in a row, beneath the attributes `test`.
fn assert_only_the_flow_is_in_test_island_1(m: &Modules, flow: &TestFlow) {
  let graph = chain(m, flow, Keep::left, Keep::left).closed_graph().with_attributes(name("test"));
  assert_eq!(
    island_assignments(&graph, &["TestSource", "TestFlow1", "TestSink"]),
    [
      ("TestSource", vec![], TEST_DEFAULT_ISLAND),
      ("TestFlow1", vec!["test".into(), "flow".into()], TEST_ISLAND_1),
      ("TestSink", vec![], TEST_DEFAULT_ISLAND),
    ]
  );
}

/// `TraversalBuilderSpec.scala:415-433`.
#[test]
fn properly_track_embedded_island_and_its_attributes() {
  let m = Modules::default();
  let flow = m.flow1().make_island(TEST_ISLAND_1).with_attributes(name("flow"));
  assert_only_the_flow_is_in_test_island_1(&m, &flow);
}

/// `TraversalBuilderSpec.scala:435-453`.
#[test]
fn properly_ignore_redundant_island_assignment() {
  let m = Modules::default();
  let flow = m.flow1().make_island(TEST_ISLAND_1).make_island(TEST_ISLAND_2).with_attributes(name("flow"));
  assert_only_the_flow_is_in_test_island_1(&m, &flow);
}

/// `TraversalBuilderSpec.scala:455-492`.
#[test]
fn mark_only_the_assigned_output_as_wired_when_a_submodule_still_has_other_unwired_outputs() {
  let m = Modules::default();
  let (b, source) = Composite::of(&m.source());
  let (b, fan_out) = b.add(&m.fan_out(), Keep::left);
  let (b, sink1) = b.add(&m.sink(), Keep::left);
  let (b, sink2) = b.add(&m.sink2(), Keep::left);
  let partial = b.wire(source, fan_out.inlet()).wire(fan_out.out(0), sink1);
  assert!(!partial.is_unwired(fan_out.out(0)));
  assert!(partial.is_unwired(fan_out.out(1)));

  let graph = partial.wire(fan_out.out(1), sink2).closed();
  m.materialize(&graph).assert_slots(&[
    ("TestSource.out0", "TestFanOut2.in0"),
    ("TestFanOut2.out0", "TestSink.in0"),
    ("TestFanOut2.out1", "TestSink2.in0"),
  ]);
}

fn same_stage<G>(found: &StageRef<G>, stage: &StageRef<G>) -> bool {
  Arc::ptr_eq(&found.as_arc(), &stage.as_arc())
}

/// `stage` as a graph, which a `GraphStage` is in Pekko.
fn graph_of<G: GraphStage<Mat = NotUsed>>(stage: &StageRef<G>) -> GraphFragment<G::Shape, NotUsed>
where
  G::Shape: Shape,
{
  GraphFragment::from_stage::<G>(stage.clone())
}

/// Asserts that no value presented source is found in `source` behind an asynchronous boundary or with another
/// materialized value.
fn assert_hidden_by_async_and_another_value<T: Send + 'static>(source: &Source<T>) {
  let boundary = source.clone().async_boundary();
  assert!(TraversalBuilder::get_value_presented_source(boundary.graph()).is_none());
  let mapped = source.clone().map_materialized_value(|_| "Mat");
  assert!(TraversalBuilder::get_value_presented_source(mapped.graph()).is_none());
}

/// `TraversalBuilderSpec.scala:495-498`.
#[test]
fn find_source_empty_via_traversal_builder_with_is_empty_source() {
  assert!(TraversalBuilder::is_empty_source(&EmptySource::<Element>::graph()));
}

/// `TraversalBuilderSpec.scala:500-504`. There is one `Source::empty` for both DSLs, so this asks for a second
/// reference to it.
#[test]
fn find_javadsl_source_empty_via_traversal_builder_with_is_empty_source() {
  let [first, second] = [(); 2].map(|()| Source::<Element>::empty());
  assert!(TraversalBuilder::is_empty_source(second.graph()));
  assert!(first.graph() == second.graph());
}

/// `TraversalBuilderSpec.scala:506-509`.
#[test]
fn find_scaladsl_source_empty_via_traversal_builder_with_is_empty_source() {
  assert!(TraversalBuilder::is_empty_source(Source::<Element>::empty().graph()));
}

/// `TraversalBuilderSpec.scala:511-520`.
#[test]
fn find_source_single_via_traversal_builder() {
  assert_eq!(*TraversalBuilder::get_single_source(Source::single("a").graph()).unwrap().elem(), "a");
  assert!(TraversalBuilder::get_single_source(Source::from_vec(vec!["a", "b"]).graph()).is_none());

  let single_source_a = StageRef::new(SingleSource::new("a"));
  let found = TraversalBuilder::get_single_source(&graph_of(&single_source_a)).unwrap();
  assert!(same_stage(&found, &single_source_a));

  assert!(TraversalBuilder::get_single_source(Source::single("c").async_boundary().graph()).is_none());
  let mapped = Source::single("d").map_materialized_value(|_| "Mat");
  assert!(TraversalBuilder::get_single_source(mapped.graph()).is_none());
}

/// `TraversalBuilderSpec.scala:522-531`.
#[test]
fn find_source_single_via_traversal_builder_with_get_value_presented_source() {
  let find = |graph: &GraphFragment<_, _>| match TraversalBuilder::get_value_presented_source(graph) {
    | Some(ValuePresentedSource::Single(single)) => single,
    | _ => panic!("a single source is found"),
  };
  assert_eq!(*find(Source::single("a").graph()).elem(), "a");
  let single_source_a = StageRef::new(SingleSource::new("a"));
  assert!(same_stage(&find(&graph_of(&single_source_a)), &single_source_a));

  assert_hidden_by_async_and_another_value(&Source::single("c"));
}

/// Asserts that `graph` is found as the stage of `Source.empty`.
fn assert_found_as_empty(graph: &GraphFragment<Outlet<Element>, NotUsed>) {
  let found = TraversalBuilder::get_value_presented_source(graph);
  assert!(matches!(found, Some(ValuePresentedSource::Empty(_))));
}

/// `TraversalBuilderSpec.scala:533-539`.
#[test]
fn find_source_empty_via_traversal_builder_with_get_value_presented_source() {
  assert_found_as_empty(&EmptySource::graph());
  assert_hidden_by_async_and_another_value(&Source::<Element>::empty());
}

/// `TraversalBuilderSpec.scala:541-548`. There is one `Source::empty` for both DSLs.
#[test]
fn find_javadsl_source_empty_via_traversal_builder_with_get_value_presented_source() {
  let empty_source = Source::<Element>::empty();
  assert_found_as_empty(empty_source.graph());
  assert_hidden_by_async_and_another_value(&empty_source);
}

/// `TraversalBuilderSpec.scala:577-588`.
#[test]
fn find_source_iterable_via_traversal_builder_with_get_value_presented_source_seq_input() {
  let find = |graph: &GraphFragment<_, _>| match TraversalBuilder::get_value_presented_source(graph) {
    | Some(ValuePresentedSource::Iterable(iterable)) => iterable,
    | _ => panic!("an iterable source is found"),
  };
  let iterable = vec!["a", "b", "c"];
  assert_eq!(find(Source::from_vec(iterable.clone()).graph()).elements(), iterable);
  let iterable_source = StageRef::new(IterableSource::new(iterable.clone()));
  assert!(same_stage(&find(&graph_of(&iterable_source)), &iterable_source));

  assert_hidden_by_async_and_another_value(&Source::from_vec(iterable));
}

/// `TraversalBuilderSpec.scala:637-648`.
#[test]
fn find_source_failed_via_traversal_builder_with_get_value_presented_source() {
  let find = |graph: &GraphFragment<Outlet<Element>, _>| match TraversalBuilder::get_value_presented_source(graph) {
    | Some(ValuePresentedSource::Failed(failed)) => failed,
    | _ => panic!("a failed source is found"),
  };
  let failure = StreamError::from_message("failure");
  assert!(find(Source::failed(failure.clone()).graph()).failure().same_instance(&failure));
  let failed_source_a = StageRef::new(FailedSource::new(failure.clone()));
  assert!(same_stage(&find(&graph_of(&failed_source_a)), &failed_source_a));

  assert_hidden_by_async_and_another_value(&Source::<Element>::failed(failure));
}

/// Not a case of the original spec. `Source(Seq(a))` is `Source.single(a)` (`Source.scala:441`).
#[test]
fn a_source_of_one_element_is_found_as_a_single_source() {
  assert_eq!(*TraversalBuilder::get_single_source(Source::from_vec(vec!["a"]).graph()).unwrap().elem(), "a");
}

/// Not a case of the original spec. The materializer has no phase for the tag, as `phases(tag)` has none in
/// Pekko (`PhasedFusingActorMaterializer.scala:248`), and finds that out when it enters the island.
#[test]
fn an_island_with_an_unknown_tag_is_refused_when_it_is_entered() {
  let m = Modules::default();
  let graph = chain(&m, &m.flow1().make_island(TEST_ISLAND_1), Keep::left, Keep::left).closed();
  let (_system, materializer) = started_system("TraversalBuilderSpec");
  let refusal = graph.run(&materializer).expect_err("no phase runs the island");
  assert_eq!(refusal.to_string(), "no phase for the island tag TestIsland1");
  let created: Vec<_> = m.visits.lock().unwrap().iter().map(|visit| visit.module).collect();
  assert_eq!(created, ["TestSource"]);
}

/// Not a case of the original spec.
#[test]
fn rejects_traversal_while_output_ports_remain_unwired() {
  let mut b = TraversalBuilder::new(2);
  assert_eq!(b.unwired_outs(), 2);
  let refused = |count| Some(TraversalBuilderError::UnwiredOutputs { count });
  assert_eq!(b.complete().unwrap_err().downcast_ref().copied(), refused(2));
  assert_eq!(b.build_traversal().unwrap_err().downcast_ref().copied(), refused(2));
  b.wire_out(0, 1).unwrap();
  assert_eq!(b.unwired_outs(), 1);
  assert_eq!(b.complete().unwrap_err().downcast_ref().copied(), refused(1));
  b.wire_out(1, 2).unwrap();
  assert_eq!(b.unwired_outs(), 0);
  b.push_atomic(1, 0, 0, idle_stage(NotUsed));
  assert_eq!(b.build_traversal().unwrap_err().downcast_ref(), Some(&TraversalBuilderError::Incomplete));
  b.complete().unwrap();
  assert!(b.build_traversal().is_ok());
}

/// Not a case of the original spec.
#[test]
fn composite_import_and_nested_async_islands() {
  let (_system, mat) = started_system_with_dispatchers("TraversalBuilderSpec", &["child-island"]);
  let mut inner = TraversalBuilder::atomic(1, 0, 1, idle_stage(42u32));
  inner.set_attributes(Attributes::dispatcher("child-island"));

  let mut outer = TraversalBuilder::new(0);
  outer.import_steps(inner);
  assert_eq!(outer.unwired_outs(), 1);
  outer.wire_out(0, 0).unwrap();
  outer.push_atomic(2, 1, 0, idle_stage(99u32));
  outer.add_keep_both();
  outer.set_attributes(Attributes::async_boundary());
  outer.complete().unwrap();

  let t = outer.build_traversal().unwrap();
  assert!(matches!(t.steps()[0], TraversalStep::PushAttributes(_)));
  assert!(matches!(t.steps()[1], TraversalStep::EnterIsland(_)));
  let (l, r) = mat.materialize_traversal(&t).unwrap().downcast::<(MatValue, MatValue)>().unwrap();
  assert_eq!(l.downcast::<u32>().unwrap(), 42);
  assert_eq!(r.downcast::<u32>().unwrap(), 99);
}
