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

//! Port of `stream-tests/.../impl/LinearTraversalBuilderSpec.scala` (#1888).

//!
//! Pekko appends to a `LinearTraversalBuilder`. Here `Source`, `Flow` and `Sink` append, and
//! [`GraphDsl`] adds and wires the ports of a composite.

use std::{
  mem,
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, NameAttribute},
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment, GraphStage, Mat},
  shape::{FlowShape, Inlet, Outlet, Shape},
  stage::{CreateContext, StageLogic},
  traversal::{Keep, MatValue, NotUsed, TraversalBuilder, TraversalStep},
};

use crate::support::{idle_logic, idle_stage, started_system};

/// The element type of every port (`Any` in `TraversalTestUtils.scala`).
type Element = u8;
type TestSource = Source<Element, &'static str>;
type TestFlow = Flow<Element, Element, &'static str>;
type TestSink = Sink<Element, &'static str>;

/// What one module got when the materializer created it.
struct Visit {
  module: &'static str,
  inlets: Vec<usize>,
  outlets: Vec<usize>,
  names: Vec<String>,
}

type Visits = Arc<Mutex<Vec<Visit>>>;

/// A module that records its connections and its attributes (`TraversalTestUtils.scala:27-93`).
struct TestModule<S> {
  module: &'static str,
  value: &'static str,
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
    Ok((idle_logic(in_connections, out_connections), self.value))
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
    [module, value, name]: [&'static str; 3],
    ports: (usize, usize),
    shape: fn(usize) -> S,
  ) -> GraphFragment<S, &'static str> {
    GraphFragment::from_stage(TestModule { module, value, name, ports, shape, visits: self.visits.clone() })
  }

  /// A module inside a graph that [`GraphDsl`] builds. Its attributes are the ones of the graph.
  fn composite<S: Shape + 'static>(
    &self,
    [module, value, name]: [&'static str; 3],
    ports: (usize, usize),
    shape: fn(usize) -> S,
  ) -> GraphFragment<S, &'static str> {
    let inner = self.module([module, value, name], ports, shape).with_attributes(Attributes::none());
    GraphFragment::new(move |builder| inner.add_to(builder)).with_attributes(Attributes::name(name))
  }

  fn source(&self) -> TestSource {
    Source::from_graph(self.module(["source", "TestSource", "testSource"], (0, 1), source_shape))
  }

  fn sink(&self) -> TestSink {
    Sink::from_graph(self.module(["sink", "TestSink", "testSink"], (1, 0), sink_shape))
  }

  fn flow1(&self) -> TestFlow {
    Flow::from_graph(self.module(["flow1", "TestFlow1", "testFlow1"], (1, 1), flow_shape))
  }

  fn flow2(&self) -> TestFlow {
    Flow::from_graph(self.module(["flow2", "TestFlow2", "testFlow2"], (1, 1), flow_shape))
  }

  fn composite_source(&self) -> TestSource {
    Source::from_graph(self.composite(["sourceC", "TestSource", "testSource"], (0, 1), source_shape))
  }

  fn composite_sink(&self) -> TestSink {
    Sink::from_graph(self.composite(["sinkC", "TestSink", "testSink"], (1, 0), sink_shape))
  }

  fn composite_flow1(&self) -> TestFlow {
    Flow::from_graph(self.composite(["flowC1", "TestFlowC1", "testFlowC1"], (1, 1), flow_shape))
  }

  fn composite_flow2(&self) -> TestFlow {
    Flow::from_graph(self.composite(["flowC2", "TestFlowC2", "testFlowC2"], (1, 1), flow_shape))
  }

  /// Runs `graph` and puts every port into the slot of its connection
  /// (`TraversalTestUtils.scala:120-216`).
  fn materialize<M: Send + 'static>(&self, graph: &RunnableGraph<M>) -> MaterializationResult<M> {
    let (_system, materializer) = started_system("LinearTraversalBuilderSpec");
    let value = graph.run(&materializer).expect("the graph materializes");
    let visits = mem::take(&mut *self.visits.lock().unwrap());
    let connections = visits.iter().map(|visit| visit.inlets.len()).sum();
    let mut slots = vec![(String::new(), String::new()); connections];
    for visit in &visits {
      for &slot in &visit.outlets {
        slots[slot].0 = format!("{}.out", visit.module);
      }
      for &slot in &visit.inlets {
        slots[slot].1 = format!("{}.in", visit.module);
      }
    }
    let attributes = visits.into_iter().map(|visit| (visit.module, visit.names)).collect();
    MaterializationResult { slots, value, attributes }
  }
}

/// The outcome of one materialization (`TraversalTestUtils.scala:95-107`).
struct MaterializationResult<M> {
  /// The outlet and the inlet of each connection.
  slots: Vec<(String, String)>,
  value: M,
  /// Each module with the names it inherits, the outermost first, in the order of the visit.
  attributes: Vec<(&'static str, Vec<String>)>,
}

impl<M> MaterializationResult<M> {
  fn connections(&self) -> Vec<(&str, &str)> {
    self.slots.iter().map(|(out, input)| (out.as_str(), input.as_str())).collect()
  }

  fn assigned(&self) -> Vec<(&str, Vec<&str>)> {
    self.attributes.iter().map(|(module, names)| (*module, names.iter().map(String::as_str).collect())).collect()
  }

  /// Asserts the number of connections, and the outlet and the inlet in every slot.
  fn assert_slots(&self, expected: &[(&str, &str)]) {
    assert_eq!(self.connections(), expected);
  }

  /// Asserts the connections without their slots. Pekko visits the module that was appended last first
  /// (`TraversalBuilder.scala:1113-1114`), and [`GraphDsl`] visits the modules in the order in which they
  /// were added, so the slots of the original case differ here. The ledger does not count such a test.
  fn assert_connections(&self, expected: &[(&str, &str)]) {
    let (mut connections, mut expected) = (self.connections(), expected.to_vec());
    connections.sort_unstable();
    expected.sort_unstable();
    assert_eq!(connections, expected);
  }

  /// Asserts the attributes of every module without the order of the visit, which differs as in
  /// [`Self::assert_connections`].
  fn assert_attributes_in_any_order(&self, expected: &[(&str, &[&str])]) {
    let mut assigned = self.assigned();
    let mut expected: Vec<(&str, Vec<&str>)> =
      expected.iter().map(|(module, names)| (*module, names.to_vec())).collect();
    assigned.sort_unstable();
    expected.sort_unstable();
    assert_eq!(assigned, expected);
  }
}

fn source_shape(stage: usize) -> Outlet<Element> {
  Outlet::new(stage, 0)
}

fn sink_shape(stage: usize) -> Inlet<Element> {
  Inlet::new(stage, 0)
}

fn flow_shape(stage: usize) -> FlowShape<Element, Element> {
  FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0))
}

fn name(name: &str) -> Attributes {
  Attributes::name(name)
}

/// Builds a closed graph from the ports and values that `block` adds and wires.
fn composite<M: Send + 'static>(
  block: impl FnOnce(&mut GraphDsl) -> Result<Mat<M>, GraphWiringError>,
) -> RunnableGraph<M> {
  let mut builder = GraphDsl::new();
  let value = block(&mut builder).expect("the graph is composed correctly");
  RunnableGraph::from_graph(builder.build(value).expect("every port is wired"))
}

/// The graph without a module (`LinearTraversalBuilder.empty()`).
fn empty() -> GraphFragment<(), NotUsed> {
  GraphFragment::new(|builder| Ok(((), builder.not_used())))
}

/// Adds `graph` behind `empty`, which has no port to wire.
fn append_to_empty<S, E, N, V>(
  empty: &GraphFragment<(), E>,
  graph: &GraphFragment<S, N>,
  combine: impl Fn(E, N) -> V + Send + Sync + 'static,
) -> GraphFragment<S, V>
where
  S: Shape,
  E: Send + 'static,
  N: Send + 'static,
  V: Send + 'static,
{
  GraphFragment::new(|builder| {
    let ((), left) = empty.add_to(builder)?;
    let (shape, right) = graph.add_to(builder)?;
    Ok((shape, builder.combine(left, right, combine)?))
  })
}

/// `LinearTraversalBuilderSpec.scala:38-48`.
#[test]
fn work_with_a_single_source_and_sink() {
  let m = Modules::default();
  let graph = m.source().to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_slots(&[("source.out", "sink.in")]);
}

/// `LinearTraversalBuilderSpec.scala:50-65`.
#[test]
fn work_with_two_flows() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.flow1(), Keep::left).via_mat(m.flow2(), Keep::left).to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow2.out", "sink.in"),
    ("flow1.out", "flow2.in"),
    ("source.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:67-81`.
#[test]
fn work_with_two_flows_wired_in_opposite_order() {
  let m = Modules::default();
  let s1 = m.flow2().to_mat(m.sink(), Keep::left);
  let s2 = m.flow1().to_mat(s1, Keep::left);
  let graph = m.source().to_mat(s2, Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow2.out", "sink.in"),
    ("flow1.out", "flow2.in"),
    ("source.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:83-98`.
#[test]
fn work_with_two_flows_wired_in_an_irregular_order() {
  let m = Modules::default();
  let source2 = m.source().via_mat(m.flow1(), Keep::left);
  let sink2 = m.flow2().to_mat(m.sink(), Keep::left);
  let graph = source2.to_mat(sink2, Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow2.out", "sink.in"),
    ("flow1.out", "flow2.in"),
    ("source.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:100-119`.
#[test]
fn work_with_a_flow_appended_to_its_imported_self() {
  let m = Modules::default();
  let flow1 = m.flow1();
  let graph = m.source().via_mat(flow1.clone(), Keep::left).via_mat(flow1, Keep::left).to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow1.out", "sink.in"),
    ("flow1.out", "flow1.in"),
    ("source.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:121-138`.
#[test]
fn work_with_a_nested_flow_chain() {
  let m = Modules::default();
  let nested_flows = m.flow1().via_mat(m.flow2(), Keep::left);
  let graph = m.source().via_mat(nested_flows, Keep::left).to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow2.out", "sink.in"),
    ("flow1.out", "flow2.in"),
    ("source.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:140-162`.
#[test]
fn work_with_a_nested_flow_chain_used_twice_appended_to_self() {
  let m = Modules::default();
  let nested_flows = m.flow1().via_mat(m.flow2(), Keep::left);
  let graph =
    m.source().via_mat(nested_flows.clone(), Keep::left).via_mat(nested_flows, Keep::left).to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow2.out", "sink.in"),
    ("flow1.out", "flow2.in"),
    ("flow2.out", "flow1.in"),
    ("flow1.out", "flow2.in"),
    ("source.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:164-172`.
#[test]
fn work_with_a_flow_wired_to_self() {
  let m = Modules::default();
  let graph = composite(|b| {
    let (flow, value) = m.flow1().graph().add_to(b)?;
    b.connect(flow.outlet(), flow.inlet())?;
    Ok(value)
  });
  m.materialize(&graph).assert_slots(&[("flow1.out", "flow1.in")]);
}

/// `LinearTraversalBuilderSpec.scala:174-185`.
#[test]
fn work_with_a_two_flows_wired_back_to_self() {
  let m = Modules::default();
  let flows = m.flow1().via_mat(m.flow2(), Keep::left);
  let graph = composite(|b| {
    let (flow, value) = flows.graph().add_to(b)?;
    b.connect(flow.outlet(), flow.inlet())?;
    Ok(value)
  });
  m.materialize(&graph).assert_connections(&[("flow1.out", "flow2.in"), ("flow2.out", "flow1.in")]);
}

/// `LinearTraversalBuilderSpec.scala:187-198`.
#[test]
fn work_with_flow_appended_to_self_then_wired_back_to_self() {
  let m = Modules::default();
  let flows = m.flow1().via_mat(m.flow1(), Keep::left);
  let graph = composite(|b| {
    let (flow, value) = flows.graph().add_to(b)?;
    b.connect(flow.outlet(), flow.inlet())?;
    Ok(value)
  });
  m.materialize(&graph).assert_slots(&[("flow1.out", "flow1.in"), ("flow1.out", "flow1.in")]);
}

/// `LinearTraversalBuilderSpec.scala:200-211`.
#[test]
fn be_able_to_be_used_with_a_composite_source() {
  let m = Modules::default();
  let graph = composite(|b| {
    let (source, value) = m.composite_source().graph().add_to(b)?;
    let (sink, right) = m.sink().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    b.connect(source, sink)?;
    Ok(value)
  });
  m.materialize(&graph).assert_slots(&[("sourceC.out", "sink.in")]);
}

/// `LinearTraversalBuilderSpec.scala:213-224`.
#[test]
fn be_able_to_be_used_with_a_composite_sink() {
  let m = Modules::default();
  let graph = composite(|b| {
    let (sink, value) = m.composite_sink().graph().add_to(b)?;
    let (source, right) = m.source().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    b.connect(source, sink)?;
    Ok(value)
  });
  m.materialize(&graph).assert_slots(&[("source.out", "sinkC.in")]);
}

/// `LinearTraversalBuilderSpec.scala:226-245`.
#[test]
fn be_able_to_be_joined_with_a_composite_flow() {
  let m = Modules::default();
  let embedded_flow = m.flow1().via_mat(m.flow2(), Keep::left);
  let graph = composite(|b| {
    let (composite, value) = m.composite_flow1().graph().add_to(b)?;
    let (embedded, right) = embedded_flow.graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    b.connect(composite.outlet(), embedded.inlet())?;
    b.connect(embedded.outlet(), composite.inlet())?;
    Ok(value)
  });
  m.materialize(&graph).assert_connections(&[
    ("flow2.out", "flowC1.in"),
    ("flow1.out", "flow2.in"),
    ("flowC1.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:247-262`.
#[test]
fn be_able_to_use_a_linear_flow_with_composite_source_and_sink() {
  let m = Modules::default();
  let graph = composite(|b| {
    let (source, value) = m.composite_source().graph().add_to(b)?;
    let (sink, right) = m.composite_sink().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    let (flow, right) = m.flow1().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    b.connect(source, flow.inlet())?;
    b.connect(flow.outlet(), sink)?;
    Ok(value)
  });
  m.materialize(&graph).assert_slots(&[("flow1.out", "sinkC.in"), ("sourceC.out", "flow1.in")]);
}

/// `LinearTraversalBuilderSpec.scala:264-273`.
#[test]
fn be_able_to_add_a_flow_to_an_empty_composite_and_join_to_itself() {
  let m = Modules::default();
  let graph = composite(|b| {
    let empty = b.not_used();
    let (flow, right) = m.flow1().graph().add_to(b)?;
    b.connect(flow.outlet(), flow.inlet())?;
    b.combine(empty, right, Keep::left)
  });
  m.materialize(&graph).assert_slots(&[("flow1.out", "flow1.in")]);
}

/// `LinearTraversalBuilderSpec.scala:275-284`.
#[test]
fn be_able_to_embed_a_composite_sink_in_a_linear_traversal() {
  let m = Modules::default();
  let graph = m.source().to_mat(m.composite_sink(), Keep::left);
  m.materialize(&graph).assert_slots(&[("source.out", "sinkC.in")]);
}

/// `LinearTraversalBuilderSpec.scala:290-303`.
#[test]
fn be_able_to_embed_a_composite_flow_in_a_linear_traversal() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.composite_flow1(), Keep::left).to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[("flowC1.out", "sink.in"), ("source.out", "flowC1.in")]);
}

/// `LinearTraversalBuilderSpec.scala:305-327`.
#[test]
fn be_able_to_embed_a_composite_sink_with_an_irregular_wiring() {
  let m = Modules::default();
  let sink = Sink::from_graph(GraphFragment::new(|b| {
    let (flow2, value) = m.composite_flow2().graph().add_to(b)?;
    let (sink, right) = m.composite_sink().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    let (flow1, right) = m.composite_flow1().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    b.connect(flow2.outlet(), sink)?;
    b.connect(flow1.outlet(), flow2.inlet())?;
    Ok((flow1.inlet(), value))
  }));
  let graph = m.source().to_mat(sink, Keep::left);
  m.materialize(&graph).assert_slots(&[
    ("flowC1.out", "flowC2.in"),
    ("flowC2.out", "sinkC.in"),
    ("source.out", "flowC1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:329-345`.
#[test]
fn be_able_to_embed_a_composite_flow_multiple_times_appended_to_self() {
  let m = Modules::default();
  let flow = m.composite_flow1();
  let graph = m.source().via_mat(flow.clone(), Keep::left).via_mat(flow, Keep::left).to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flowC1.out", "sink.in"),
    ("flowC1.out", "flowC1.in"),
    ("source.out", "flowC1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:347-371`.
#[test]
fn be_able_to_embed_a_composite_flow_multiple_times_appended_to_self_alternating_with_linear_flow() {
  let m = Modules::default();
  let graph = m
    .source()
    .via_mat(m.composite_flow1(), Keep::left)
    .via_mat(m.flow1(), Keep::left)
    .via_mat(m.composite_flow1(), Keep::left)
    .via_mat(m.flow1(), Keep::left)
    .to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow1.out", "sink.in"),
    ("flowC1.out", "flow1.in"),
    ("flow1.out", "flowC1.in"),
    ("flowC1.out", "flow1.in"),
    ("source.out", "flowC1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:373-403`.
#[test]
fn be_able_to_embed_a_composite_flow_wrapped_in_linear_if_the_input_port_is_of_the_second_flow() {
  let m = Modules::default();
  let composite = GraphFragment::new(|b| {
    let (composite2, value) = m.composite_flow2().graph().add_to(b)?;
    let (composite1, right) = m.composite_flow1().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    let (flow1, right) = m.flow1().graph().add_to(b)?;
    let value = b.combine(value, right, Keep::left)?;
    b.connect(composite1.outlet(), composite2.inlet())?;
    b.connect(composite2.outlet(), flow1.inlet())?;
    Ok((FlowShape::new(composite1.inlet(), flow1.outlet()), value))
  });
  let embedded = Flow::from_graph(append_to_empty(&empty(), &composite, Keep::left));
  let graph = m.source().via_mat(embedded, Keep::left).to_mat(m.sink(), Keep::left);
  m.materialize(&graph).assert_connections(&[
    ("flow1.out", "sink.in"),
    ("flowC1.out", "flowC2.in"),
    ("source.out", "flowC1.in"),
    ("flowC2.out", "flow1.in"),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:405-413`.
#[test]
fn properly_materialize_empty_builder() {
  let m = Modules::default();
  let graph = composite(|b| Ok(empty().add_to(b)?.1));
  let result = m.materialize(&graph);
  result.assert_slots(&[]);
  assert_eq!(result.value, NotUsed);
}

/// `LinearTraversalBuilderSpec.scala:415-422`.
#[test]
fn properly_propagate_materialized_value_with_keep_left() {
  let m = Modules::default();
  let graph = m.source().to_mat(m.sink(), Keep::left);
  assert_eq!(m.materialize(&graph).value, "TestSource");
}

/// `LinearTraversalBuilderSpec.scala:424-435`.
#[test]
fn keep_mapped_materialized_value_of_empty_builder() {
  let m = Modules::default();
  let mapped = empty().map_materialized_value(|_| "NOTUSED");
  let source = Source::from_graph(append_to_empty(&mapped, m.source().graph(), Keep::left));
  let graph = source.to_mat(m.sink(), Keep::left);
  assert_eq!(m.materialize(&graph).value, "NOTUSED");
}

/// `LinearTraversalBuilderSpec.scala:437-444`.
#[test]
fn properly_propagate_materialized_value_with_keep_right() {
  let m = Modules::default();
  let graph = m.source().to_mat(m.sink(), Keep::right);
  assert_eq!(m.materialize(&graph).value, "TestSink");
}

/// `LinearTraversalBuilderSpec.scala:446-453`.
#[test]
fn properly_propagate_materialized_value_with_keep_both() {
  let m = Modules::default();
  let graph = m.source().to_mat(m.sink(), Keep::both);
  assert_eq!(m.materialize(&graph).value, ("TestSource", "TestSink"));
}

/// `LinearTraversalBuilderSpec.scala:455-463`.
#[test]
fn properly_propagate_materialized_value_with_keep_left_with_flow_in_middle() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.flow1(), Keep::left).to_mat(m.sink(), Keep::left);
  assert_eq!(m.materialize(&graph).value, "TestSource");
}

/// `LinearTraversalBuilderSpec.scala:465-473`.
#[test]
fn properly_propagate_materialized_value_with_keep_right_with_flow_in_middle_1() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.flow1(), Keep::right).to_mat(m.sink(), Keep::left);
  assert_eq!(m.materialize(&graph).value, "TestFlow1");
}

/// `LinearTraversalBuilderSpec.scala:475-483`.
#[test]
fn properly_propagate_materialized_value_with_keep_right_with_composite_flow_in_middle() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.composite_flow1(), Keep::right).to_mat(m.sink(), Keep::left);
  assert_eq!(m.materialize(&graph).value, "TestFlowC1");
}

/// `LinearTraversalBuilderSpec.scala:485-496`.
#[test]
fn properly_propagate_materialized_value_with_keep_right_with_composite_source_as_start() {
  let m = Modules::default();
  let source = Source::from_graph(append_to_empty(&empty(), m.composite_source().graph(), Keep::right));
  let graph = source.via_mat(m.flow1(), Keep::left).to_mat(m.sink(), Keep::left);
  assert_eq!(m.materialize(&graph).value, "TestSource");
}

/// `LinearTraversalBuilderSpec.scala:498-507`.
#[test]
fn properly_propagate_materialized_value_with_keep_right_with_composite_sink_as_end() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.flow1(), Keep::left).to_mat(m.composite_sink(), Keep::right);
  assert_eq!(m.materialize(&graph).value, "TestSink");
}

/// `LinearTraversalBuilderSpec.scala:509-520`.
#[test]
fn properly_propagate_materialized_value_with_keep_both_and_all_composite() {
  let m = Modules::default();
  let source = Source::from_graph(append_to_empty(&empty(), m.composite_source().graph(), Keep::both));
  let graph = source.via_mat(m.composite_flow1(), Keep::both).to_mat(m.composite_sink(), Keep::both);
  assert_eq!(m.materialize(&graph).value, (((NotUsed, "TestSource"), "TestFlowC1"), "TestSink"));
}

/// `LinearTraversalBuilderSpec.scala:522-530`.
#[test]
fn properly_propagate_materialized_value_with_keep_right_with_flow_in_middle_2() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.flow1(), Keep::left).to_mat(m.sink(), Keep::right);
  assert_eq!(m.materialize(&graph).value, "TestSink");
}

/// `LinearTraversalBuilderSpec.scala:532-540`.
#[test]
fn properly_propagate_materialized_value_with_keep_both_with_flow_in_middle_1() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.flow1(), Keep::both).to_mat(m.sink(), Keep::left);
  assert_eq!(m.materialize(&graph).value, ("TestSource", "TestFlow1"));
}

/// `LinearTraversalBuilderSpec.scala:542-550`.
#[test]
fn properly_propagate_materialized_value_with_keep_both_with_flow_in_middle_2() {
  let m = Modules::default();
  let graph = m.source().via_mat(m.flow1(), Keep::both).to_mat(m.sink(), Keep::both);
  assert_eq!(m.materialize(&graph).value, (("TestSource", "TestFlow1"), "TestSink"));
}

/// `LinearTraversalBuilderSpec.scala:552-561`.
#[test]
fn properly_map_materialized_value() {
  let m = Modules::default();
  let graph = m
    .source()
    .via_mat(m.flow1(), Keep::right)
    .to_mat(m.sink(), Keep::left)
    .map_materialized_value(|value| format!("MAPPED: {value}"));
  assert_eq!(m.materialize(&graph).value, "MAPPED: TestFlow1");
}

/// `LinearTraversalBuilderSpec.scala:563-575`.
#[test]
fn properly_map_materialized_value_nested() {
  let m = Modules::default();
  let flow = m.flow1().map_materialized_value(|value| format!("M1: {value}"));
  let graph = m
    .source()
    .via_mat(flow, Keep::right)
    .to_mat(m.sink(), Keep::left)
    .map_materialized_value(|value| format!("M2: {value}"));
  assert_eq!(m.materialize(&graph).value, "M2: M1: TestFlow1");
}

/// `LinearTraversalBuilderSpec.scala:577-588`.
#[test]
fn properly_set_attributes_for_whole_chain() {
  let m = Modules::default();
  let graph = m.source().to_mat(m.sink(), Keep::left).with_attributes(name("test"));
  m.materialize(&graph)
    .assert_attributes_in_any_order(&[("sink", &["test", "testSink"]), ("source", &["test", "testSource"])]);
}

/// `LinearTraversalBuilderSpec.scala:590-602`.
#[test]
fn properly_accumulate_attributes_in_chain() {
  let m = Modules::default();
  let graph = m.source().with_attributes(name("source")).to_mat(m.sink(), Keep::left).with_attributes(name("test"));
  m.materialize(&graph)
    .assert_attributes_in_any_order(&[("sink", &["test", "testSink"]), ("source", &["test", "source"])]);
}

/// `LinearTraversalBuilderSpec.scala:604-618`.
#[test]
fn overwrite_last_attributes_until_a_new_module_is_added() {
  let m = Modules::default();
  let graph = m
    .source()
    .with_attributes(name("source"))
    .with_attributes(name("source2"))
    .to_mat(m.sink(), Keep::left)
    .with_attributes(name("test"))
    .with_attributes(name("test2"));
  m.materialize(&graph)
    .assert_attributes_in_any_order(&[("sink", &["test2", "testSink"]), ("source", &["test2", "source2"])]);
}

/// `LinearTraversalBuilderSpec.scala:620-633`.
#[test]
fn propagate_attributes_to_embedded_linear_sink_and_source() {
  let m = Modules::default();
  let graph = m
    .source()
    .with_attributes(name("source"))
    .to_mat(m.sink().with_attributes(name("sink")), Keep::left)
    .with_attributes(name("test"));
  m.materialize(&graph).assert_attributes_in_any_order(&[("sink", &["test", "sink"]), ("source", &["test", "source"])]);
}

/// `LinearTraversalBuilderSpec.scala:635-651`.
#[test]
fn propagate_attributes_to_embedded_linear_flow() {
  let m = Modules::default();
  let graph = m
    .source()
    .with_attributes(name("source"))
    .via_mat(m.flow1().with_attributes(name("flow")), Keep::left)
    .with_attributes(name("compositeSource"))
    .to_mat(m.sink().with_attributes(name("sink")), Keep::left)
    .with_attributes(name("test"));
  m.materialize(&graph).assert_attributes_in_any_order(&[
    ("sink", &["test", "sink"]),
    ("flow1", &["test", "compositeSource", "flow"]),
    ("source", &["test", "compositeSource", "source"]),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:653-668`.
#[test]
fn propagate_attributes_to_embedded_composite_sink() {
  let m = Modules::default();
  let graph = m
    .source()
    .with_attributes(name("source"))
    .via_mat(m.flow1().with_attributes(name("flow")), Keep::left)
    .to_mat(m.composite_sink().with_attributes(name("sink")), Keep::left)
    .with_attributes(name("test"));
  m.materialize(&graph).assert_attributes_in_any_order(&[
    ("sinkC", &["test", "sink"]),
    ("flow1", &["test", "flow"]),
    ("source", &["test", "source"]),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:670-692`.
#[test]
fn propagate_attributes_to_embedded_composite_source() {
  let m = Modules::default();
  let source = m.composite_source().with_attributes(name("source"));
  let source =
    Source::from_graph(append_to_empty(&empty(), source.graph(), Keep::left)).with_attributes(name("source-outer"));
  let graph = source
    .via_mat(m.flow1().with_attributes(name("flow")), Keep::left)
    .to_mat(m.sink().with_attributes(name("sink")), Keep::left)
    .with_attributes(name("test"));
  m.materialize(&graph).assert_attributes_in_any_order(&[
    ("sink", &["test", "sink"]),
    ("flow1", &["test", "flow"]),
    ("sourceC", &["test", "source-outer", "source"]),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:694-712`.
#[test]
fn propagate_attributes_to_embedded_composite_flow() {
  let m = Modules::default();
  let graph = m
    .source()
    .with_attributes(name("source"))
    .via_mat(m.composite_flow1().with_attributes(name("flow")), Keep::left)
    .to_mat(m.sink().with_attributes(name("sink")), Keep::left)
    .with_attributes(name("test"));
  m.materialize(&graph).assert_attributes_in_any_order(&[
    ("sink", &["test", "sink"]),
    ("flowC1", &["test", "flow"]),
    ("source", &["test", "source"]),
  ]);
}

/// `LinearTraversalBuilderSpec.scala:714-726`.
#[test]
fn properly_append_a_source_to_empty_linear() {
  let m = Modules::default();
  let source = Source::from_graph(append_to_empty(&empty(), m.source().graph(), Keep::right));
  let graph = source.to_mat(m.sink(), Keep::right);
  m.materialize(&graph).assert_slots(&[("source.out", "sink.in")]);
}

/// `LinearTraversalBuilderSpec.scala:728-740`.
#[test]
fn properly_append_a_sink_to_empty_linear() {
  let m = Modules::default();
  let nested_sink = Sink::from_graph(append_to_empty(&empty(), m.sink().graph(), Keep::right));
  let graph = m.source().to_mat(nested_sink, Keep::right);
  m.materialize(&graph).assert_slots(&[("source.out", "sink.in")]);
}

/// `LinearTraversalBuilderSpec.scala:742-758`.
#[test]
fn properly_append_a_flow_to_empty_linear() {
  let m = Modules::default();
  let nested_flow = Flow::from_graph(append_to_empty(&empty(), m.flow1().graph(), Keep::right));
  let graph = m.source().via_mat(nested_flow, Keep::right).to_mat(m.sink(), Keep::right);
  m.materialize(&graph).assert_connections(&[("flow1.out", "sink.in"), ("source.out", "flow1.in")]);
}

/// `LinearTraversalBuilderSpec.scala:760-772`.
#[test]
fn properly_append_a_composite_source_to_empty_linear() {
  let m = Modules::default();
  let source = Source::from_graph(append_to_empty(&empty(), m.composite_source().graph(), Keep::right));
  let graph = source.to_mat(m.sink(), Keep::right);
  m.materialize(&graph).assert_slots(&[("sourceC.out", "sink.in")]);
}

/// `LinearTraversalBuilderSpec.scala:774-786`.
#[test]
fn properly_append_a_composite_sink_to_empty_linear() {
  let m = Modules::default();
  let nested_sink = Sink::from_graph(append_to_empty(&empty(), m.composite_sink().graph(), Keep::right));
  let graph = m.source().to_mat(nested_sink, Keep::right);
  m.materialize(&graph).assert_slots(&[("source.out", "sinkC.in")]);
}

/// `LinearTraversalBuilderSpec.scala:788-804`.
#[test]
fn properly_append_a_composite_flow_to_empty_linear() {
  let m = Modules::default();
  let nested_flow = Flow::from_graph(append_to_empty(&empty(), m.composite_flow1().graph(), Keep::right));
  let graph = m.source().via_mat(nested_flow, Keep::right).to_mat(m.sink(), Keep::right);
  m.materialize(&graph).assert_connections(&[("flowC1.out", "sink.in"), ("source.out", "flowC1.in")]);
}

#[test]
fn single_source_and_sink_linear_wiring() {
  let (_system, mat) = started_system("LinearTraversalBuilderSpec");
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 1, idle_stage("src"));
  b.push_atomic(2, 1, 0, idle_stage("sink"));
  b.add_keep_left();
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();
  assert_eq!(t.linear_default_offset(), -1);
  assert!(!t.is_rewired_first_to());
  let out = mat.materialize_traversal(&t).unwrap().downcast::<&'static str>().unwrap();
  assert_eq!(out, "src");
}

#[test]
fn linear_keep_left_right_both_none_and_custom_compose() {
  let (_system, mat) = started_system("LinearTraversalBuilderSpec");

  // Keep.left
  let mut b_left = TraversalBuilder::linear();
  b_left.push_atomic(1, 0, 1, idle_stage(10u32));
  b_left.push_atomic(2, 1, 0, idle_stage(20u32));
  b_left.add_keep_left();
  b_left.complete().unwrap();
  assert_eq!(mat.materialize_traversal(&b_left.build_traversal().unwrap()).unwrap().downcast::<u32>().unwrap(), 10);

  // Keep.right
  let mut b_right = TraversalBuilder::linear();
  b_right.push_atomic(1, 0, 1, idle_stage(10u32));
  b_right.push_atomic(2, 1, 0, idle_stage(20u32));
  b_right.add_keep_right();
  b_right.complete().unwrap();
  assert_eq!(mat.materialize_traversal(&b_right.build_traversal().unwrap()).unwrap().downcast::<u32>().unwrap(), 20);

  // Keep.both
  let mut b_both = TraversalBuilder::linear();
  b_both.push_atomic(1, 0, 1, idle_stage(10u32));
  b_both.push_atomic(2, 1, 0, idle_stage(20u32));
  b_both.add_keep_both();
  b_both.complete().unwrap();
  let (l, r) =
    mat.materialize_traversal(&b_both.build_traversal().unwrap()).unwrap().downcast::<(MatValue, MatValue)>().unwrap();
  assert_eq!(Keep::both(l.downcast::<u32>().unwrap(), r.downcast::<u32>().unwrap()), (10, 20));

  // Keep.none
  let mut b_none = TraversalBuilder::linear();
  b_none.push_atomic(1, 0, 1, idle_stage(10u32));
  b_none.push_atomic(2, 1, 0, idle_stage(20u32));
  b_none.add_keep_none();
  b_none.complete().unwrap();
  assert_eq!(
    mat.materialize_traversal(&b_none.build_traversal().unwrap()).unwrap().downcast::<NotUsed>().unwrap(),
    NotUsed
  );

  // Custom reverse-order compose
  let mut b_custom = TraversalBuilder::linear();
  b_custom.push_atomic(1, 0, 1, idle_stage(String::from("left")));
  b_custom.push_atomic(2, 1, 0, idle_stage(String::from("right")));
  b_custom.add_custom_compose(|l, r| {
    let ls = l.downcast::<String>().unwrap();
    let rs = r.downcast::<String>().unwrap();
    Ok(MatValue::new(format!("{ls}-{rs}")))
  });
  b_custom.complete().unwrap();
  assert_eq!(
    mat.materialize_traversal(&b_custom.build_traversal().unwrap()).unwrap().downcast::<String>().unwrap(),
    "left-right"
  );
}

#[test]
fn linear_embedded_composite_rewires_first_input_offset() {
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 1, 1, idle_stage(NotUsed));
  b.rewire_first_to(2).unwrap();
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();
  assert_eq!(t.linear_default_offset(), 2);
  assert!(t.is_rewired_first_to());
}

#[test]
fn linear_transform_mat_and_async_attributes_wrapping() {
  let (_system, mat) = started_system("LinearTraversalBuilderSpec");
  let counter = Arc::new(AtomicU32::new(0));
  let c = counter.clone();
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 1, idle_stage(3u32));
  b.transform_mat(move |v| {
    c.fetch_add(1, Ordering::SeqCst);
    let n = v.downcast::<u32>().unwrap();
    Ok(MatValue::new(n * 2))
  });
  b.set_attributes(Attributes::async_boundary());
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();
  assert!(matches!(t.steps().first(), Some(TraversalStep::PushAttributes(_))));
  assert!(matches!(t.steps().get(1), Some(TraversalStep::EnterIsland(_))));
  let res = mat.materialize_traversal(&t).unwrap().downcast::<u32>().unwrap();
  assert_eq!(res, 6);
  assert_eq!(counter.load(Ordering::SeqCst), 1);
}
