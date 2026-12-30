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

//! Port of `stream-tests/.../scaladsl/GraphBackedFlowSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::collections::HashSet;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Publisher, Subscriber},
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::{junction::Merge, GraphDsl, GraphFlow, GraphFragment},
  shape::{FlowShape, Shape},
  sync::Arc,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSubscriber};

use super::stream_system::StreamSystem;

const STD_REQUESTS: usize = 10;

fn std_result() -> HashSet<i32> {
  (1..=10).collect()
}

fn source1() -> Source<i32> {
  Source::from_vec((0..=3).collect())
}

/// Runs `case` on a system configured like `GraphFlowSpec` (`GraphBackedFlowSpec.scala:52-57`)
/// and checks that no stage outlives it (`StreamSpec.scala:60-69`).
fn run_case(case: impl FnOnce(&StreamSystem)) {
  let system = StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"));
  StreamTestKit::assert_all_stages_stopped(&system, || case(&system));
}

/// Adds `graph` and drops its materialized value (`Builder.add`).
fn add<S: Shape, M: Send + 'static>(b: &mut GraphDsl, graph: &GraphFragment<S, M>) -> S {
  let (shape, mat) = graph.add_to(b).expect("the graph joins the builder");
  b.discard(mat).expect("the value belongs to the builder");
  shape
}

/// `GraphFlowSpec.partialGraph` (`GraphBackedFlowSpec.scala:30-47`).
fn partial_graph() -> GraphFlow<i32, String, NotUsed> {
  GraphFlow::new(|b| {
    let source2 = add(b, Source::from_vec((4..=9).collect()).graph());
    let source3 = add(b, Source::<i32>::empty().graph());
    let source4 = add(b, Source::<String>::empty().graph());

    let in_merge = b.add(Merge::<i32>::new(2, false).expect("two inputs"));
    let out_merge = b.add(Merge::<String>::new(2, false).expect("two inputs"));
    let m2 = b.add(Merge::<i32>::new(2, false).expect("two inputs"));

    let times_two = add(b, Flow::from_function(|i: i32| i * 2).graph());
    let half = add(b, Flow::from_function(|i: i32| i / 2).graph());
    let inc_to_string = add(b, Flow::from_function(|i: i32| (i + 1).to_string()).graph());

    b.from(in_merge.outlet()).via(&times_two)?.to(m2.in_port(0))?;
    b.from(m2.outlet()).via(&half)?.via(&inc_to_string)?.to(out_merge.in_port(0))?;

    b.from(source2).to(in_merge.in_port(0))?;
    b.from(source3).to(m2.in_port(1))?;
    b.from(source4).to(out_merge.in_port(1))?;
    Ok((FlowShape::new(in_merge.in_port(1), out_merge.outlet()), b.not_used()))
  })
}

/// `GraphFlowSpec.validateProbe` (`GraphBackedFlowSpec.scala:65-75`).
fn validate_probe(probe: &TestSubscriber<i32>, requests: usize, result: HashSet<i32>) {
  let subscription = probe.expect_subscription();

  let collected: HashSet<i32> = (0..requests)
    .map(|_| {
      subscription.request(1).expect("request");
      probe.expect_next_pf(|&elem| Some(elem))
    })
    .collect();

  assert_eq!(collected, result);
  probe.expect_complete();
}

fn parse_int(s: String) -> i32 {
  s.parse::<i32>().expect("integer string")
}

/// GraphDSLs when turned into flows should: work with a Source and Sink
/// (`GraphBackedFlowSpec.scala:79-89`).
#[test]
fn flows_work_with_a_source_and_sink() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let flow = Flow::from_graph(GraphFlow::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      let to_int = add(b, Flow::from_function(parse_int).graph());
      b.from(partial.outlet()).to(to_int.inlet())?;
      Ok((FlowShape::new(partial.inlet(), to_int.outlet()), mat))
    }));

    source1().via(flow).to(Sink::from_subscriber(probe.clone())).run(system).expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into flows should: be transformable with a Pipe
/// (`GraphBackedFlowSpec.scala:91-101`).
#[test]
fn flows_be_transformable_with_a_pipe() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let flow = Flow::from_graph(GraphFlow::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      Ok((FlowShape::new(partial.inlet(), partial.outlet()), mat))
    }));

    source1()
      .via(flow)
      .via(Flow::from_function(parse_int))
      .to(Sink::from_subscriber(probe.clone()))
      .run(system)
      .expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into flows should: work with another GraphFlow
/// (`GraphBackedFlowSpec.scala:103-117`).
#[test]
fn flows_work_with_another_graph_flow() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let flow1 = Flow::from_graph(GraphFlow::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      Ok((FlowShape::new(partial.inlet(), partial.outlet()), mat))
    }));

    let flow2 = Flow::from_graph(GraphFlow::new(|b| {
      let (import_flow, mat) = Flow::from_function(parse_int).graph().add_to(b)?;
      Ok((FlowShape::new(import_flow.inlet(), import_flow.outlet()), mat))
    }));

    source1().via(flow1).via(flow2).to(Sink::from_subscriber(probe.clone())).run(system).expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into flows should: be reusable multiple times
/// (`GraphBackedFlowSpec.scala:119-135`).
#[test]
fn flows_be_reusable_multiple_times() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let flow = Flow::from_graph(GraphFlow::new(|b| {
      let (import_flow, mat) = Flow::from_function(|i: i32| i * 2).graph().add_to(b)?;
      Ok((FlowShape::new(import_flow.inlet(), import_flow.outlet()), mat))
    }));

    let mut b = GraphDsl::new();
    let source = add(&mut b, Source::from_vec((1..=5).collect()).graph());
    let first = add(&mut b, flow.graph());
    let second = add(&mut b, flow.graph());
    let sink = add(&mut b, Sink::from_subscriber(probe.clone()).graph());
    b.from(source).via(&first).unwrap().via(&second).unwrap().to(sink).unwrap();

    RunnableGraph::from_graph(b.build_closed().expect("closed graph")).run(system).expect("the stream runs");

    validate_probe(&probe, 5, HashSet::from([4, 8, 12, 16, 20]));
  });
}

/// GraphDSLs when turned into sources should: work with a Sink
/// (`GraphBackedFlowSpec.scala:139-152`).
#[test]
fn sources_work_with_a_sink() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let source = Source::from_graph(GraphFragment::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      let src1 = add(b, source1().graph());
      let to_int = add(b, Flow::from_function(parse_int).graph());
      b.from(src1).to(partial.inlet())?;
      b.from(partial.outlet()).to(to_int.inlet())?;
      Ok((to_int.outlet(), mat))
    }));

    source.to(Sink::from_subscriber(probe.clone())).run(system).expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into sources should: work with a Sink when having KeyedSource inside
/// (`GraphBackedFlowSpec.scala:154-161`).
#[test]
fn sources_work_with_a_sink_when_having_keyed_source_inside() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();
    let source = Source::<i32, Arc<dyn Subscriber<i32>>>::as_subscriber();
    let mm: Arc<dyn Subscriber<i32>> =
      source.to(Sink::from_subscriber(probe.clone())).run(system).expect("the stream runs");
    source1().to(Sink::from_subscriber(mm)).run(system).expect("the upstream runs");

    validate_probe(&probe, 4, (0..=3).collect());
  });
}

/// GraphDSLs when turned into sources should: be transformable with a Pipe
/// (`GraphBackedFlowSpec.scala:163-177`).
#[test]
fn sources_be_transformable_with_a_pipe() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let source = Source::from_graph(GraphFragment::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      let src1 = add(b, source1().graph());
      b.from(src1).to(partial.inlet())?;
      Ok((partial.outlet(), mat))
    }));

    source
      .via(Flow::from_function(parse_int))
      .to(Sink::from_subscriber(probe.clone()))
      .run(system)
      .expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into sources should: work with an GraphFlow
/// (`GraphBackedFlowSpec.scala:179-196`).
#[test]
fn sources_work_with_a_graph_flow() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let source = Source::from_graph(GraphFragment::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      let src1 = add(b, source1().graph());
      b.from(src1).to(partial.inlet())?;
      Ok((partial.outlet(), mat))
    }));

    let flow = Flow::from_graph(GraphFlow::new(|b| {
      let (import_flow, mat) = Flow::from_function(parse_int).graph().add_to(b)?;
      Ok((FlowShape::new(import_flow.inlet(), import_flow.outlet()), mat))
    }));

    source.via(flow).to(Sink::from_subscriber(probe.clone())).run(system).expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into sources should: be reusable multiple times
/// (`GraphBackedFlowSpec.scala:198-218`).
#[test]
fn sources_be_reusable_multiple_times() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();

    let source = Source::from_graph(GraphFragment::new(|b| {
      let (s, mat) = Source::from_vec((1..=5).collect()).graph().add_to(b)?;
      let times_two = add(b, Flow::from_function(|i: i32| i * 2).graph());
      b.from(s).to(times_two.inlet())?;
      Ok((times_two.outlet(), mat))
    }));

    let mut b = GraphDsl::new();
    let (s1, m1) = source.graph().add_to(&mut b).unwrap();
    let (s2, m2) = source.graph().add_to(&mut b).unwrap();
    let mat = b.combine(m1, m2, Keep::both).unwrap();
    let merge = b.add(Merge::<i32>::new(2, false).expect("two inputs"));
    let times_ten = add(&mut b, Flow::from_function(|i: i32| i * 10).graph());
    let sink = add(&mut b, Sink::from_subscriber(probe.clone()).graph());
    b.from(s1).to(merge.in_port(0)).unwrap();
    b.from(merge.outlet()).to(sink).unwrap();
    b.from(s2).via(&times_ten).unwrap().to(merge.in_port(1)).unwrap();

    RunnableGraph::from_graph(b.build(mat).expect("closed graph")).run(system).expect("the stream runs");

    validate_probe(&probe, 10, HashSet::from([2, 4, 6, 8, 10, 20, 40, 60, 80, 100]));
  });
}

/// GraphDSLs when turned into sinks should: work with a Source
/// (`GraphBackedFlowSpec.scala:221-231`).
#[test]
fn sinks_work_with_a_source() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();
    let probe_for_sink = probe.clone();

    let sink = Sink::from_graph(GraphFragment::new(move |b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      let to_int = add(b, Flow::from_function(parse_int).graph());
      let subscriber_sink = add(b, Sink::from_subscriber(probe_for_sink).graph());
      b.from(partial.outlet()).via(&to_int)?.to(subscriber_sink)?;
      Ok((partial.inlet(), mat))
    }));

    source1().to(sink).run(system).expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into sinks should: work with a Source when having KeyedSink inside
/// (`GraphBackedFlowSpec.scala:233-244`).
#[test]
fn sinks_work_with_a_source_when_having_keyed_sink_inside() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();
    let pub_sink = Sink::<i32, _>::as_publisher(false);

    let sink = Sink::from_graph(GraphFragment::new(move |b| pub_sink.graph().add_to(b)));

    let mm = source1().run_with(&sink, system).expect("the upstream runs");
    Source::from_publisher(mm).to(Sink::from_subscriber(probe.clone())).run(system).expect("the downstream runs");

    validate_probe(&probe, 4, (0..=3).collect());
  });
}

/// GraphDSLs when turned into sinks should: be transformable with a Pipe
/// (`GraphBackedFlowSpec.scala:246-261`).
#[test]
fn sinks_be_transformable_with_a_pipe() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();
    let probe_for_sink = probe.clone();

    let sink = Sink::from_graph(GraphFragment::new(move |b| {
      let (partial, m1) = partial_graph().add_to(b)?;
      let (flow, m2) = Flow::from_function(parse_int).graph().add_to(b)?;
      let to_int = add(b, Flow::from_function(parse_int).graph());
      let subscriber_sink = add(b, Sink::from_subscriber(probe_for_sink).graph());
      b.from(flow.outlet()).to(partial.inlet())?;
      b.from(partial.outlet()).via(&to_int)?.to(subscriber_sink)?;
      Ok((flow.inlet(), b.combine(m1, m2, Keep::both)?))
    }));

    let i_sink = Flow::from_function(|i: i32| i.to_string()).to_mat(sink, Keep::left);
    source1().to(i_sink).run(system).expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when turned into sinks should: work with a GraphFlow
/// (`GraphBackedFlowSpec.scala:263-279`).
#[test]
fn sinks_work_with_a_graph_flow() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();
    let probe_for_sink = probe.clone();

    let flow = Flow::from_graph(GraphFlow::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      Ok((FlowShape::new(partial.inlet(), partial.outlet()), mat))
    }));

    let sink = Sink::from_graph(GraphFragment::new(move |b| {
      let (flow, mat) = Flow::from_function(parse_int).graph().add_to(b)?;
      let subscriber_sink = add(b, Sink::from_subscriber(probe_for_sink).graph());
      b.from(flow.outlet()).to(subscriber_sink)?;
      Ok((flow.inlet(), mat))
    }));

    source1().via(flow).to(sink).run(system).expect("the stream runs");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when used together should: materialize properly
/// (`GraphBackedFlowSpec.scala:283-330`).
#[test]
fn used_together_materialize_properly() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();
    let in_source = Source::<i32, Arc<dyn Subscriber<i32>>>::as_subscriber();
    let out_sink = Sink::<i32, _>::as_publisher(false);

    let flow = Flow::from_graph(GraphFlow::new(|b| {
      let (partial, mat) = partial_graph().add_to(b)?;
      let to_int = add(b, Flow::from_function(parse_int).graph());
      b.from(partial.outlet()).to(to_int.inlet())?;
      Ok((FlowShape::new(partial.inlet(), to_int.outlet()), mat))
    }));

    let source = Source::from_graph(GraphFragment::new(move |b| {
      let (flow, m1) = Flow::from_function(|i: i32| i.to_string()).graph().add_to(b)?;
      let (src, m2) = in_source.graph().add_to(b)?;
      b.from(src).to(flow.inlet())?;
      Ok((flow.outlet(), b.combine(m1, m2, Keep::right)?))
    }));

    let sink = Sink::from_graph(GraphFragment::new(move |b| {
      let (flow, m1) = Flow::from_function(parse_int).graph().add_to(b)?;
      let (snk, m2) = out_sink.graph().add_to(b)?;
      b.from(flow.outlet()).to(snk)?;
      Ok((flow.inlet(), b.combine(m1, m2, Keep::right)?))
    }));

    let mut b = GraphDsl::new();
    let (src, m1) = source.graph().add_to(&mut b).unwrap();
    let (f, m2) = flow.graph().add_to(&mut b).unwrap();
    let (snk, m3) = sink.graph().add_to(&mut b).unwrap();
    let m12 = b.combine(m1, m2, Keep::both).unwrap();
    let m123 = b.combine(m12, m3, |(a, b), c| (a, b, c)).unwrap();
    let to_int = add(&mut b, Flow::from_function(parse_int).graph());
    let to_string = add(&mut b, Flow::from_function(|i: i32| i.to_string()).graph());
    b.from(src).via(&to_int).unwrap().to(f.inlet()).unwrap();
    b.from(f.outlet()).via(&to_string).unwrap().to(snk).unwrap();

    let (subscriber, _, publisher) =
      RunnableGraph::from_graph(b.build(m123).expect("closed graph")).run(system).expect("the stream runs");

    source1()
      .run_with(&Sink::as_publisher(false), system)
      .expect("the upstream runs")
      .subscribe(subscriber)
      .expect("subscribe upstream");
    publisher.subscribe(probe.clone()).expect("subscribe downstream");

    validate_probe(&probe, STD_REQUESTS, std_result());
  });
}

/// GraphDSLs when used together should: allow connecting source to sink directly
/// (`GraphBackedFlowSpec.scala:332-360`).
#[test]
fn used_together_allow_connecting_source_to_sink_directly() {
  run_case(|system| {
    let probe = TestSubscriber::<i32>::manual_probe();
    let in_source = Source::<i32, Arc<dyn Subscriber<i32>>>::as_subscriber();
    let out_sink = Sink::<i32, _>::as_publisher(false);

    let source = Source::from_graph(GraphFragment::new(move |b| in_source.graph().add_to(b)));
    let sink = Sink::from_graph(GraphFragment::new(move |b| out_sink.graph().add_to(b)));

    let mut b = GraphDsl::new();
    let (src, m1) = source.graph().add_to(&mut b).unwrap();
    let (snk, m2) = sink.graph().add_to(&mut b).unwrap();
    let mat = b.combine(m1, m2, Keep::both).unwrap();
    b.from(src).to(snk).unwrap();

    let (subscriber, publisher) =
      RunnableGraph::from_graph(b.build(mat).expect("closed graph")).run(system).expect("the stream runs");

    source1()
      .run_with(&Sink::as_publisher(false), system)
      .expect("the upstream runs")
      .subscribe(subscriber)
      .expect("subscribe upstream");
    publisher.subscribe(probe.clone()).expect("subscribe downstream");

    validate_probe(&probe, 4, (0..=3).collect());
  });
}
