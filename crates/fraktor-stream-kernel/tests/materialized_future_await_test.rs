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

//! `.await` on the materialized `Future` of `Sink.head`, `Sink.foreach` and the output stream sink
//! (`Sink.scala:195,343`, `StreamConverters.scala` `fromOutputStream`).

extern crate fraktor_actor;

use std::{
  future::Future,
  pin::pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::OutputStreamSinkStage,
  operators::{basic_sources_sinks::HeadSink, sink::ForeachSink, SinkStage},
  shape::OutletId,
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_port::{BlockingByteSinkPort, PortIoError};

const OUT: OutletId = OutletId::new(0);

#[derive(Default)]
struct CountingWake(AtomicUsize);

impl Wake for CountingWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Writer;

impl BlockingByteSinkPort for Writer {
  fn write_all(&mut self, _: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

fn run<S: SinkStage>(stage: &S) -> (GraphInterpreter, S::Mat) {
  let attrs = Attributes::none();
  let env = MaterializationEnv::empty();
  let (sink, handle) = stage.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("sink");
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream));
  let mut graph = GraphInterpreter::new(vec![upstream, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  graph.execute(32);
  (graph, handle)
}

fn signal(graph: &mut GraphInterpreter, upstream: impl FnOnce(&mut StageContext<'_>)) {
  graph.with_stage_context(0, upstream).expect("upstream running");
  graph.execute(32);
}

/// Polls `task` once before and once after `complete`, and checks that completing woke the task.
fn await_across<T>(task: impl Future<Output = T>, complete: impl FnOnce()) -> T {
  let mut task = pin!(task);
  let wake = Arc::new(CountingWake::default());
  let waker = Waker::from(wake.clone());
  let mut cx = Context::from_waker(&waker);
  assert!(task.as_mut().poll(&mut cx).is_pending(), "resolved before the stream terminated");
  complete();
  assert_eq!(wake.0.load(Ordering::SeqCst), 1, "completion did not wake the awaiting task");
  match task.as_mut().poll(&mut cx) {
    | Poll::Ready(output) => output,
    | Poll::Pending => panic!("woken task found the future pending"),
  }
}

#[test]
fn head_sink_value_resolves_to_the_first_element_in_every_clone() {
  let (mut graph, handle) = run(&HeadSink::<u32>::new());
  let clone = handle.clone();
  let both = await_across(async move { (handle.await, clone.await) }, || {
    signal(&mut graph, |cx| cx.push(OUT, 7_u32).expect("push"))
  });
  assert_eq!((both.0.expect("head"), both.1.expect("clone")), (7, 7));
}

#[test]
fn head_sink_value_resolves_to_the_upstream_failure() {
  let (mut graph, handle) = run(&HeadSink::<u32>::new());
  let failure = StreamError::from_message("upstream boom");
  let raised = failure.clone();
  let outcome = await_across(handle, || signal(&mut graph, |cx| cx.fail(OUT, raised)));
  assert!(outcome.expect_err("failure").same_instance(&failure));
}

#[test]
fn head_sink_value_taken_before_await_resolves_to_a_failure() {
  let (mut graph, handle) = run(&HeadSink::<u32>::new());
  signal(&mut graph, |cx| cx.push(OUT, 7_u32).expect("push"));
  assert_eq!(handle.take_value().expect("ready").expect("head"), 7);
  let mut awaited = pin!(handle);
  match awaited.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(Err(error)) => assert_eq!(error.to_string(), "the sink value was already taken"),
    | other => panic!("taken value polled as {:?}", other.map(|r| r.map_err(|e| e.to_string()))),
  }
}

#[test]
fn foreach_sink_completion_resolves_when_upstream_finishes() {
  let (mut graph, completion) = run(&ForeachSink::<u32>::new(|_| {}));
  await_across(completion, || signal(&mut graph, |cx| cx.complete(OUT))).expect("foreach");
}

#[test]
fn output_stream_io_result_resolves_after_the_stage_closes_the_port() {
  let (mut graph, io_result) = run(&OutputStreamSinkStage::new(|| Ok(Box::new(Writer)), false));
  let result = await_across(io_result, || signal(&mut graph, |cx| cx.complete(OUT))).expect("io result");
  assert_eq!(result.count(), 0);
}
