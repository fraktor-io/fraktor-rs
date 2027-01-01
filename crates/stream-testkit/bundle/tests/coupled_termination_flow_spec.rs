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

//! Port of CoupledTerminationFlowSpec.scala (Pekko v2.0.0).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{GraphDsl, GraphFlow, GraphFragment},
  interpreter::GraphInterpreter,
  shape::{InletId, OutletId},
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::harness::GraphSeqResult;
use fraktor_stream_testkit::testkit::graph::InterpreterTestEvent::{self, Cancel, OnComplete, OnError};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphSinkProbe, GraphSourceProbe};

type EventLog = Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>;

const LIMIT: usize = 1000;
const OUTER: usize = 0;
const WRAPPED: usize = 1;

struct CoupledGraph {
  graph: GraphInterpreter,
  wrapped_sink: GraphSeqResult<i32>,
  source_events: [EventLog; 2],
  outer_sink_events: EventLog,
  sources: [usize; 2],
  sinks: [usize; 2],
  mat: &'static str,
}

impl CoupledGraph {
  fn new() -> Self {
    let sink = GraphFragment::new(|builder| {
      let (port, mat) = builder.add_mat(GraphSeqSink::new());
      Ok((port, mat))
    });
    let wrapped_source_events = EventLog::default();
    let source = {
      let events = wrapped_source_events.clone();
      GraphFragment::new(move |builder| {
        let port = builder.add(GraphSourceProbe::<u32>::new("wrapped source", events));
        let empty = builder.not_used();
        let mat = builder.map(empty, |_| "source materialized")?;
        Ok((port, mat))
      })
    };
    let flow = GraphFlow::from_sink_and_source_coupled_mat(sink, source, |sink, source| (sink, source));

    let mut b = GraphDsl::new();
    let (flow, mat) = flow.add_to(&mut b).unwrap();
    let outer_source_events = EventLog::default();
    let outer_sink_events = EventLog::default();
    let from = b.add(GraphSourceProbe::new("outer source", outer_source_events.clone()));
    let to = b.add(GraphSinkProbe::new("outer sink", outer_sink_events.clone()));
    b.connect(from, flow.inlet()).unwrap();
    b.connect(flow.outlet(), to).unwrap();
    let (mut graph, (wrapped_sink, mat)) = b.build(mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    graph.init();
    graph.execute(LIMIT);
    let wrapped_source_id = (0..from.stage()).find(|&i| graph.stage(i).label() == "wrapped source").expect("source");
    let wrapped_sink_id = (0..from.stage())
      .find(|&i| i != wrapped_source_id && graph.stage(i).has_in_handler(0) && !graph.stage(i).has_out_handler(0))
      .expect("sink");
    Self {
      graph,
      wrapped_sink,
      source_events: [outer_source_events, wrapped_source_events],
      outer_sink_events,
      sources: [from.stage(), wrapped_source_id],
      sinks: [to.stage(), wrapped_sink_id],
      mat,
    }
  }

  fn complete(&mut self, source: usize) {
    self.graph.with_stage_context(self.sources[source], |cx| cx.complete(OutletId::new(0))).unwrap();
    self.execute();
  }

  fn cancel(&mut self, sink: usize) {
    self.graph.with_stage_context(self.sinks[sink], |cx| cx.cancel(InletId::new(0), None)).unwrap();
    self.execute();
  }

  fn fail(&mut self, source: usize, error: &StreamError) {
    self.graph.with_stage_context(self.sources[source], |cx| cx.fail(OutletId::new(0), error.clone())).unwrap();
    self.execute();
  }

  fn execute(&mut self) {
    self.graph.execute(LIMIT);
    assert!(self.graph.is_completed());
  }

  fn expect_cancel(&self, source: usize, cause: Option<&StreamError>) {
    let label = ["outer source", "wrapped source"][source];
    let expected = Cancel(label.into(), cause.cloned());
    assert!(self.source_events[source].lock().unwrap().contains(&expected));
  }

  fn expect_outer_terminal(&self, failure: Option<&StreamError>) {
    let expected = match failure {
      | Some(error) => OnError("outer sink".into(), error.clone()),
      | None => OnComplete("outer sink".into()),
    };
    assert!(self.outer_sink_events.lock().unwrap().contains(&expected));
  }
}

#[test]
fn completed_wrapped_source_completes_wrapped_sink() {
  let mut stream = CoupledGraph::new();
  stream.complete(WRAPPED);
  assert_eq!(stream.wrapped_sink.terminal(), Some(Ok(())));
}

#[test]
fn cancelled_wrapped_sink_cancels_wrapped_source() {
  let mut stream = CoupledGraph::new();
  stream.cancel(WRAPPED);
  stream.expect_cancel(WRAPPED, None);
}

#[test]
fn failing_wrapped_source_fails_wrapped_sink() {
  let mut stream = CoupledGraph::new();
  stream.fail(WRAPPED, &StreamError::from_message("BOOM!"));
  assert_eq!(stream.wrapped_sink.terminal(), Some(Err("BOOM!".to_owned())));
}

#[test]
fn support_usage_with_graphs() {
  let mut stream = CoupledGraph::new();
  assert_eq!(stream.mat, "source materialized");
  stream.complete(OUTER);
  stream.expect_cancel(WRAPPED, None);
}

/// `CoupledTerminationFlowSpec.scala:81-100`.
///
/// The original runs each row in a materializer. There the callback of `Source.maybe`'s future (`:255`) tells the
/// cancellation of the wrapped source to a probe. Here no future takes part: one call of `GraphInterpreter::execute`
/// runs the row to its end on the test thread, and the handlers of the probe stages record each signal. So nothing
/// waits for a waker, and `MaybePromise` has none. `maybe_source_spec.rs` covers that a cancelled `Source::maybe`
/// ends its promise with `None`.
#[test]
fn test_interpreter_effects_table() {
  let boom = StreamError::from_message("Boom");
  for source in [OUTER, WRAPPED] {
    let mut stream = CoupledGraph::new();
    stream.complete(source);
    assert_eq!(stream.wrapped_sink.terminal(), Some(Ok(())));
    stream.expect_outer_terminal(None);
    stream.expect_cancel(1 - source, None);

    let mut stream = CoupledGraph::new();
    stream.fail(source, &boom);
    assert_eq!(stream.wrapped_sink.terminal(), Some(Err("Boom".to_owned())));
    stream.expect_outer_terminal(Some(&boom));
    stream.expect_cancel(1 - source, Some(&boom));
  }

  let mut stream = CoupledGraph::new();
  stream.cancel(OUTER);
  assert_eq!(stream.wrapped_sink.terminal(), Some(Ok(())));
  stream.expect_cancel(WRAPPED, None);
  stream.expect_cancel(OUTER, None);

  let mut stream = CoupledGraph::new();
  stream.cancel(WRAPPED);
  stream.expect_outer_terminal(None);
  stream.expect_cancel(WRAPPED, None);
  stream.expect_cancel(OUTER, None);
}
