// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowJoinSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::{
  collections::BTreeSet,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  graph_ops::{
    junction::{Broadcast, Concat, Interleave, Merge, MergePreferred},
    zip_unzip::Zip,
    GraphDsl, GraphFlow, GraphFragment,
  },
  materializer::StreamMaterializer,
  operators::{BufferStage, OverflowStrategy},
  shape::FlowShape,
  stage::MaterializationEnv,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphSourceProbe, GraphVecSource};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};

use super::{interpreter_spec::grouped, stream_system::StreamSystem};

const LIMIT: usize = 1_000;
const TRAVELER: &str = "lonely traveler";
type Travel = &'static str;
type EventLog = Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>;

fn run_cycle<M: Send + 'static>(flow: GraphFlow<Travel, Travel, M>, events: EventLog) -> (GraphInterpreterSpecKit, M) {
  let mut builder = GraphDsl::new();
  let cycle = flow.join(GraphFlow::identity());
  let ((), mat) = cycle.add_to(&mut builder).unwrap();
  let (interpreter, mat) = builder.build(mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  (GraphInterpreterSpecKit::from_interpreter(interpreter, events), mat)
}

fn expect_traveler(kit: &mut GraphInterpreterSpecKit) {
  assert!(kit.last_events().contains(&InterpreterTestEvent::OnNext("sink".into(), format!("{TRAVELER:?}"))));
}

/// Runs the closed `cycle` on stream actors, with the input buffer of the spec (`FlowJoinSpec.scala:24-26`).
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}

fn run<M: Send + 'static>(cycle: &GraphFragment<(), M>, mat: &StreamMaterializer) -> M {
  let mut builder = GraphDsl::new();
  let ((), value) = cycle.add_to(&mut builder).expect("the cycle is wired");
  mat.materialize_graph(&builder.build(value).expect("a closed graph")).expect("the stream runs")
}

/// `filter(_ % 2 == 1).map(_ * 10).buffer(size, backpressure).take(size)` (`FlowJoinSpec.scala:50-54`).
///
/// `filter` and `take` are typed operators of `FlowWithContext` only, so the elements carry an empty context.
fn odd_times_ten(size: u32) -> GraphFlow<i32, i32, NotUsed> {
  let tens = FlowWithContext::as_source_with_context(|_: &i32| ()).filter(|x| x % 2 == 1).map(|x| x * 10);
  let buffered = tens.as_flow().via_stage(BufferStage::new(size, OverflowStrategy::Backpressure));
  let taken = FlowWithContext::as_source_with_context(|_: &(i32, ())| ()).take(size as usize);
  buffered.via(taken.as_flow()).via(Flow::from_function(|((x, ()), ())| x)).graph().clone()
}

/// A Flow using join must: allow for cycles (`FlowJoinSpec.scala:32-62`).
#[test]
fn allow_for_cycles() {
  let end = 47;
  let odd = (0..=end).filter(|x| x % 2 == 1);
  let expected: BTreeSet<i32> = (0..=end).chain(odd.map(|x| x * 10)).collect();
  let probe = TestSubscriber::manual_probe();
  let subscriber = probe.clone();
  let flow1 = GraphFlow::new(move |b| {
    let merge = b.add(Merge::new(2, false).unwrap());
    let broadcast = b.add(Broadcast::new(2, false).unwrap());
    let (source, source_mat) = Source::from_vec((0..=end).collect()).graph().add_to(b)?;
    let (grouped, mat) = grouped(1_000).graph().add_to(b)?;
    let (sink, sink_mat) = Sink::from_subscriber(subscriber).graph().add_to(b)?;
    b.discard(source_mat)?;
    b.discard(sink_mat)?;
    b.connect(source, merge.in_port(0))?;
    b.connect(merge.outlet(), broadcast.inlet())?;
    b.connect(broadcast.out(0), grouped.inlet())?;
    b.connect(grouped.outlet(), sink)?;
    Ok((FlowShape::new(merge.in_port(1), broadcast.out(1)), mat))
  });

  let mat = stream_system();
  run(&flow1.join(odd_times_ten(24)), &mat);

  let sub = probe.expect_subscription();
  sub.request(1).expect("request");
  let received: BTreeSet<i32> = probe.expect_next_n(1).remove(0).into_iter().collect();
  assert_eq!(received, expected);
  sub.cancel().expect("cancel");
}

/// A Flow using join must: allow for merge cycle (`FlowJoinSpec.scala:64-79`).
#[test]
fn allow_for_merge_cycle() {
  let events = EventLog::default();
  let log = events.clone();
  let flow = GraphFlow::new(move |b| {
    let source = b.add(GraphVecSource::new([TRAVELER]));
    let merge = b.add(Merge::new(2, false).unwrap());
    let broadcast = b.add(Broadcast::new(2, true).unwrap());
    let sink = b.add(GraphSinkProbe::new("sink", log));
    b.connect(source, merge.in_port(0))?;
    b.connect(merge.outlet(), broadcast.inlet())?;
    b.connect(broadcast.out(0), sink)?;
    let empty = b.not_used();
    let mat = b.map(empty, move |_| sink.stage())?;
    Ok((FlowShape::new(merge.in_port(1), broadcast.out(1)), mat))
  });
  let (mut kit, sink) = run_cycle(flow, events);
  kit.request_downstream(sink, LIMIT);
  expect_traveler(&mut kit);
  kit.cancel_downstream(sink, None, LIMIT);
  assert!(kit.interpreter().is_completed());
}

/// A Flow using join must: allow for merge preferred cycle (`FlowJoinSpec.scala:81-96`).
#[test]
fn allow_for_merge_preferred_cycle() {
  let flow = GraphFlow::new(|b| {
    let (source, source_mat) = Source::single(TRAVELER).graph().add_to(b)?;
    let merge = b.add(MergePreferred::<Travel>::new(1, false).unwrap());
    let broadcast = b.add(Broadcast::<Travel>::new(2, true).unwrap());
    let (sink, probe) = TestSink::probe::<Travel>().graph().add_to(b)?;
    b.discard(source_mat)?;
    b.connect(source, merge.preferred())?;
    b.connect(merge.outlet(), broadcast.inlet())?;
    b.connect(broadcast.out(0), sink)?;
    Ok((FlowShape::new(merge.in_port(0), broadcast.out(1)), probe))
  });

  let mat = stream_system();
  let probe = run(&flow.join(GraphFlow::identity()), &mat);
  probe.request(1).expect_next(TRAVELER);
  probe.cancel();
}

/// A Flow using join must: allow for zip cycle (`FlowJoinSpec.scala:98-126`).
#[test]
fn allow_for_zip_cycle() {
  type Pair = (Travel, Travel);
  let flow = GraphFlow::new(|b| {
    let (source, source_mat) = Source::from_vec(vec!["traveler1", "traveler2"]).graph().add_to(b)?;
    let zip = b.add(Zip::<Travel, Travel>::new());
    let broadcast = b.add(Broadcast::<Pair>::new(2, false).unwrap());
    let (sink, probe) = TestSink::probe::<Pair>().graph().add_to(b)?;
    b.discard(source_mat)?;
    b.connect(source, zip.in0())?;
    b.connect(zip.out(), broadcast.inlet())?;
    b.connect(broadcast.out(0), sink)?;
    Ok((FlowShape::new(zip.in1(), broadcast.out(1)), probe))
  });
  let feedback = GraphFlow::new(|b| {
    let (ignition, mat) = Source::single("ignition").graph().add_to(b)?;
    let (first, first_mat) = GraphFlow::from_fn(|pair: Pair| pair.0).add_to(b)?;
    let merge = b.add(Merge::new(2, false).unwrap());
    b.discard(first_mat)?;
    b.connect(ignition, merge.in_port(0))?;
    b.connect(first.outlet(), merge.in_port(1))?;
    Ok((FlowShape::new(first.inlet(), merge.outlet()), mat))
  });

  let mat = stream_system();
  let probe = run(&flow.join(feedback), &mat);
  probe.request(1).expect_next(("traveler1", "ignition"));
  probe.request(1).expect_next(("traveler2", "traveler1"));
}

/// A Flow using join must: allow for concat cycle (`FlowJoinSpec.scala:128-147`).
#[test]
fn allow_for_concat_cycle() {
  let events = EventLog::default();
  let log = events.clone();
  let flow = GraphFlow::new(move |b| {
    let source = b.add(GraphSourceProbe::new("source", log.clone()));
    let concat = b.add_with_detached_inputs(Concat::new(2).unwrap())?;
    let broadcast = b.add(Broadcast::new(2, true).unwrap());
    let sink = b.add(GraphSinkProbe::new("sink", log));
    b.connect(source, concat.in_port(0))?;
    b.connect(concat.outlet(), broadcast.inlet())?;
    b.connect(broadcast.out(0), sink)?;
    let empty = b.not_used();
    let mat = b.map(empty, move |_| (source.stage(), sink.stage()))?;
    Ok((FlowShape::new(concat.in_port(1), broadcast.out(1)), mat))
  });
  let (mut kit, (source, sink)) = run_cycle(flow, events);
  kit.request_downstream(sink, LIMIT);
  assert!(kit.last_events().contains(&InterpreterTestEvent::RequestOne("source".into())));
  kit.push_upstream(source, TRAVELER, LIMIT);
  expect_traveler(&mut kit);
  kit.complete_upstream(source, LIMIT);
  kit.cancel_downstream(sink, None, LIMIT);
  assert!(kit.interpreter().is_completed());
}

/// A Flow using join must: allow for interleave cycle (`FlowJoinSpec.scala:149-164`).
#[test]
fn allow_for_interleave_cycle() {
  let events = EventLog::default();
  let log = events.clone();
  let flow = GraphFlow::new(move |b| {
    let source = b.add(GraphVecSource::new([TRAVELER]));
    let interleave = b.add_with_detached_inputs(Interleave::new(2, 1, false).unwrap())?;
    let broadcast = b.add(Broadcast::new(2, true).unwrap());
    let sink = b.add(GraphSinkProbe::new("sink", log));
    b.connect(source, interleave.in_port(0))?;
    b.connect(interleave.outlet(), broadcast.inlet())?;
    b.connect(broadcast.out(0), sink)?;
    let empty = b.not_used();
    let mat = b.map(empty, move |_| sink.stage())?;
    Ok((FlowShape::new(interleave.in_port(1), broadcast.out(1)), mat))
  });
  let (mut kit, sink) = run_cycle(flow, events);
  kit.request_downstream(sink, LIMIT);
  expect_traveler(&mut kit);
  kit.cancel_downstream(sink, None, LIMIT);
  assert!(kit.interpreter().is_completed());
}
