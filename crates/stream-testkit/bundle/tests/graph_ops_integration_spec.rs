// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/GraphOpsIntegrationSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::collections::HashSet;

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::{
    junction::{Balance, Broadcast, Merge},
    GraphDsl, GraphFlow, GraphFragment, Mat,
  },
  operators::basic_sources_sinks::SinkValue,
  shape::{Inlet, Outlet, Shape},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::{
  graph_partial_spec::{add, connect_grouped, run_case},
  stage_blueprint::{await_result, head},
  stream_system::StreamSystem,
};

/// `Shuffle.ShufflePorts` (`GraphOpsIntegrationSpec.scala:30-36`).
struct ShufflePorts<In, Out> {
  in1: Inlet<In>,
  in2: Inlet<In>,
  out1: Outlet<Out>,
  out2: Outlet<Out>,
}

impl<In, Out> Shape for ShufflePorts<In, Out> {
  fn reindex(&self, offset: usize) -> Self {
    Self {
      in1: self.in1.reindex(offset),
      in2: self.in2.reindex(offset),
      out1: self.out1.reindex(offset),
      out2: self.out2.reindex(offset),
    }
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    [self.in1.inlet_ports(), self.in2.inlet_ports()].concat()
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    [self.out1.outlet_ports(), self.out2.outlet_ports()].concat()
  }
}

/// `Shuffle.apply` (`GraphOpsIntegrationSpec.scala:38-45`).
fn shuffle<In: Send + 'static, Out: Send + 'static>(
  pipeline: &Flow<In, Out, NotUsed>,
) -> GraphFragment<ShufflePorts<In, Out>, NotUsed> {
  GraphFragment::new(|b| {
    let merge = b.add(Merge::<In>::new(2, false).expect("two inputs"));
    let balance = b.add(Balance::<Out>::new(2, false).expect("two outputs"));
    let pipeline = add(b, pipeline.graph());
    b.from(merge.outlet()).via(&pipeline)?.to(balance.inlet())?;
    let ports =
      ShufflePorts { in1: merge.in_port(0), in2: merge.in_port(1), out1: balance.out(0), out2: balance.out(1) };
    Ok((ports, b.not_used()))
  })
}

/// `Source(elements) ~> inlet`.
fn connect_source(b: &mut GraphDsl, elements: &[i32], inlet: Inlet<i32>) {
  let source = add(b, Source::from_vec(elements.to_vec()).graph());
  b.connect(source, inlet).unwrap();
}

/// `outlet.map(_ + 3) ~> inlet`.
fn connect_plus_three(b: &mut GraphDsl, outlet: Outlet<i32>, inlet: Inlet<i32>) {
  let map = add(b, Flow::from_function(|element: i32| element + 3).graph());
  b.from(outlet).via(&map).unwrap().to(inlet).unwrap();
}

/// Runs the graph and awaits its `Sink.head`, whose elements it returns in order.
fn run_sorted(system: &StreamSystem, b: GraphDsl, value: Mat<SinkValue<Vec<i32>>>) -> Vec<i32> {
  let mut elements = await_result(&RunnableGraph::from_graph(b.build(value).unwrap()).run(system).unwrap());
  elements.sort_unstable();
  elements
}

/// `GraphDSL.create(sinks) { implicit b => sinkList => source ~> broadcast; sinkList.foreach(broadcast ~> _) }`
/// (`GraphOpsIntegrationSpec.scala:224-232, 251-259`).
fn broadcast_to<T: Clone + Send + 'static, M: Send + 'static>(
  source: &Source<T>,
  sinks: &[Sink<T, SinkValue<M>>],
) -> RunnableGraph<Vec<SinkValue<M>>> {
  let mut b = GraphDsl::new();
  let unused = b.not_used();
  let mut values = b.map(unused, |_| Vec::new()).unwrap();
  let mut sink_list = Vec::new();
  for sink in sinks {
    let (inlet, value) = sink.graph().add_to(&mut b).unwrap();
    values = b
      .combine(values, value, |mut values: Vec<_>, value| {
        values.push(value);
        values
      })
      .unwrap();
    sink_list.push(inlet);
  }

  let broadcast = b.add(Broadcast::<T>::new(sink_list.len(), false).unwrap());
  let outlet = add(&mut b, source.graph());
  b.from(outlet).to(broadcast.inlet()).unwrap();
  for sink in sink_list {
    b.connect_from_fan_out(&broadcast, sink).unwrap();
  }
  RunnableGraph::from_graph(b.build(values).unwrap())
}

/// GraphDSLs must: support broadcast - merge layouts (`GraphOpsIntegrationSpec.scala:58-74`).
#[test]
fn support_broadcast_merge_layouts() {
  run_case(|system| {
    let mut b = GraphDsl::new();
    let (sink, value) = head().graph().add_to(&mut b).unwrap();
    let bcast = b.add(Broadcast::new(2, false).unwrap());
    let merge = b.add(Merge::new(2, false).unwrap());

    connect_source(&mut b, &[1, 2, 3], bcast.inlet());
    b.from(bcast.out(0)).to(merge.in_port(0)).unwrap();
    connect_plus_three(&mut b, bcast.out(1), merge.in_port(1));
    connect_grouped(&mut b, merge.outlet(), 10, sink);

    assert_eq!(run_sorted(system, b, value), [1, 2, 3, 4, 5, 6]);
  });
}

/// GraphDSLs must: support balance - merge (parallelization) layouts (`GraphOpsIntegrationSpec.scala:76-94`).
#[test]
fn support_balance_merge_parallelization_layouts() {
  run_case(|system| {
    let elements: Vec<i32> = (0..=10).collect();
    let mut b = GraphDsl::new();
    let (sink, value) = head().graph().add_to(&mut b).unwrap();
    let balance = b.add(Balance::new(5, false).unwrap());
    let merge = b.add(Merge::new(5, false).unwrap());

    connect_source(&mut b, &elements, balance.inlet());
    for i in 0..5 {
      b.from(balance.out(i)).to(merge.in_port(i)).unwrap();
    }
    connect_grouped(&mut b, merge.outlet(), 22, sink);

    assert_eq!(run_sorted(system, b, value), elements);
  });
}

/// GraphDSLs must: support wikipedia Topological_sorting 2 (`GraphOpsIntegrationSpec.scala:96-146`).
#[test]
fn support_wikipedia_topological_sorting_2() {
  run_case(|system| {
    let mut b = GraphDsl::new();
    let (sink2, value2) = head().graph().add_to(&mut b).unwrap();
    let (sink9, value9) = head().graph().add_to(&mut b).unwrap();
    let (sink10, value10) = head().graph().add_to(&mut b).unwrap();
    let values = b.combine(value2, value9, Keep::both).unwrap();
    let values = b.combine(values, value10, Keep::both).unwrap();
    let b3 = b.add(Broadcast::new(2, false).unwrap());
    let b7 = b.add(Broadcast::new(2, false).unwrap());
    let b11 = b.add(Broadcast::new(3, false).unwrap());
    let m8 = b.add(Merge::new(2, false).unwrap());
    let m9 = b.add(Merge::new(2, false).unwrap());
    let m10 = b.add(Merge::new(2, false).unwrap());
    let m11 = b.add(Merge::new(2, false).unwrap());

    // First layer
    connect_source(&mut b, &[7], b7.inlet());
    b.from(b7.out(0)).to(m11.in_port(0)).unwrap();
    b.from(b7.out(1)).to(m8.in_port(0)).unwrap();

    connect_source(&mut b, &[5], m11.in_port(1));

    connect_source(&mut b, &[3], b3.inlet());
    b.from(b3.out(0)).to(m8.in_port(1)).unwrap();
    b.from(b3.out(1)).to(m10.in_port(0)).unwrap();

    // Second layer. Vertex 2 is omitted since it has only one in and out.
    b.from(m11.outlet()).to(b11.inlet()).unwrap();
    connect_grouped(&mut b, b11.out(0), 1000, sink2);
    b.from(b11.out(1)).to(m9.in_port(0)).unwrap();
    b.from(b11.out(2)).to(m10.in_port(1)).unwrap();

    b.from(m8.outlet()).to(m9.in_port(1)).unwrap();

    // Third layer
    connect_grouped(&mut b, m9.outlet(), 1000, sink9);
    connect_grouped(&mut b, m10.outlet(), 1000, sink10);

    let ((result2, result9), result10) = RunnableGraph::from_graph(b.build(values).unwrap()).run(system).unwrap();
    let sorted = |result| {
      let mut elements: Vec<i32> = await_result(result);
      elements.sort_unstable();
      elements
    };
    assert_eq!(sorted(&result2), [5, 7]);
    assert_eq!(sorted(&result9), [3, 5, 7, 7]);
    assert_eq!(sorted(&result10), [3, 5, 7]);
  });
}

/// GraphDSLs must: allow adding of flows to sources and sinks to flows (`GraphOpsIntegrationSpec.scala:148-165`).
#[test]
fn allow_adding_of_flows_to_sources_and_sinks_to_flows() {
  run_case(|system| {
    let mut b = GraphDsl::new();
    let (sink, value) = head().graph().add_to(&mut b).unwrap();
    let bcast = b.add(Broadcast::new(2, false).unwrap());
    let merge = b.add(Merge::new(2, false).unwrap());

    let doubled = Source::from_vec(vec![1, 2, 3]).via(Flow::from_function(|element| element * 2));
    let source = add(&mut b, doubled.graph());
    b.from(source).to(bcast.inlet()).unwrap();
    b.from(bcast.out(0)).to(merge.in_port(0)).unwrap();
    connect_plus_three(&mut b, bcast.out(1), merge.in_port(1));
    connect_grouped(&mut b, merge.outlet(), 10, sink);

    assert_eq!(run_sorted(system, b, value), [2, 4, 5, 6, 7, 9]);
  });
}

/// GraphDSLs must: be able to run plain flow (`GraphOpsIntegrationSpec.scala:167-184`).
#[test]
fn be_able_to_run_plain_flow() {
  run_case(|system| {
    let p = Source::from_vec(vec![1, 2, 3]).run_with(&Sink::as_publisher(false), system).unwrap();
    let s = TestSubscriber::manual_probe();
    let mut b = GraphDsl::new();
    let source = add(&mut b, Source::from_publisher(p).graph());
    let flow = add(&mut b, Flow::from_function(|element: i32| element * 2).graph());
    let sink = add(&mut b, Sink::from_subscriber(s.clone()).graph());
    b.from(source).via(&flow).unwrap().to(sink).unwrap();
    RunnableGraph::from_graph(b.build_closed().unwrap()).run(system).unwrap();

    let sub = s.expect_subscription();
    sub.request(10).unwrap();
    s.expect_next(2);
    s.expect_next(4);
    s.expect_next(6);
    s.expect_complete();
  });
}

/// GraphDSLs must: be possible to use as lego bricks (`GraphOpsIntegrationSpec.scala:186-215`).
#[test]
fn be_possible_to_use_as_lego_bricks() {
  run_case(|system| {
    let shuffler = shuffle(&Flow::from_function(|element: i32| element + 1));

    let mut b = GraphDsl::new();
    let s1 = add(&mut b, &shuffler);
    let s2 = add(&mut b, &shuffler);
    let s3 = add(&mut b, &shuffler);
    let (sink, value) = head().graph().add_to(&mut b).unwrap();
    let merge = b.add(Merge::new(2, false).unwrap());

    connect_source(&mut b, &[1, 2, 3], s1.in1);
    connect_source(&mut b, &[10, 11, 12], s1.in2);

    b.from(s1.out1).to(s2.in1).unwrap();
    b.from(s1.out2).to(s2.in2).unwrap();

    b.from(s2.out1).to(s3.in1).unwrap();
    b.from(s2.out2).to(s3.in2).unwrap();

    b.from(s3.out1).to(merge.in_port(0)).unwrap();
    b.from(s3.out2).to(merge.in_port(1)).unwrap();

    connect_grouped(&mut b, merge.outlet(), 1000, sink);

    let result = await_result(&RunnableGraph::from_graph(b.build(value).unwrap()).run(system).unwrap());
    assert_eq!(result.into_iter().collect::<HashSet<_>>(), HashSet::from([4, 5, 6, 13, 14, 15]));
  });
}

/// GraphDSLs must: be possible to use with generated components (`GraphOpsIntegrationSpec.scala:217-244`).
#[test]
fn be_possible_to_use_with_generated_components() {
  run_case(|system| {
    let sinks = ["a", "b", "c"].map(|prefix| {
      Flow::from_graph(GraphFlow::identity())
        .filter(move |element: &&str| element.starts_with(prefix))
        .to_mat(head(), Keep::right)
    });

    let g = broadcast_to(&Source::from_vec(vec!["ax", "bx", "cx"]), &sinks);
    let result: Vec<&str> = g.run(system).unwrap().iter().map(await_result).collect();

    assert_eq!(result.len(), 3);
    assert_eq!(result[0], "ax");
    assert_eq!(result[1], "bx");
    assert_eq!(result[2], "cx");
  });
}

/// GraphDSLs must: be possible to use with generated components if list has no tail
/// (`GraphOpsIntegrationSpec.scala:246-268`).
#[test]
fn be_possible_to_use_with_generated_components_if_list_has_no_tail() {
  run_case(|system| {
    let sinks = [Sink::<i32, SinkValue<Vec<i32>>>::seq()];

    let g = broadcast_to(&Source::from_vec(vec![1, 2, 3]), &sinks);
    let result: Vec<Vec<i32>> = g.run(system).unwrap().iter().map(await_result).collect();

    assert_eq!(result, [[1, 2, 3]]);
  });
}
