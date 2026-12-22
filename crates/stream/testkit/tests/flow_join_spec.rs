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

//! Port of the Merge, Concat, and Interleave cycles from FlowJoinSpec.scala (Pekko v2.0.0).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  graph_ops::{
    junction::{Broadcast, Concat, Interleave, Merge},
    GraphDsl, GraphFlow,
  },
  shape::FlowShape,
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphSourceProbe, GraphVecSource};

const LIMIT: usize = 1_000;
const TRAVELER: &str = "lonely traveler";
type Travel = &'static str;
type EventLog = Arc<Mutex<Vec<InterpreterTestEvent>>>;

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
