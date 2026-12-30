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

//! Kernel unit tests for [`OutputStreamSourceStage`] and [`OutputStreamAdapter`].

extern crate std;

use alloc::{boxed::Box, string::String, sync::Arc, task::Wake, vec, vec::Vec};
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Mutex,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use super::{super::OutputStreamSourceStage, OutputStreamAdapter};
use crate::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamDetachedError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::SourceStage,
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
  traversal::Keep,
};

struct CountWaker(AtomicUsize);

impl Wake for CountWaker {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

struct SinkState {
  items: Vec<ByteString>,
  completed: bool,
}

struct RecordingSink(Arc<Mutex<SinkState>>);

impl InHandler for RecordingSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    self.0.lock().expect("sink").items.push(chunk);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("sink").completed = true;
    Ok(())
  }
}

fn setup(max_buffer: u32) -> (GraphInterpreter, OutputStreamAdapter, Arc<Mutex<SinkState>>) {
  let attrs = Attributes::input_buffer(max_buffer, max_buffer).expect("positive buffer");
  let env = MaterializationEnv::empty();
  let (source_logic, adapter) =
    OutputStreamSourceStage::new().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let state = Arc::new(Mutex::new(SinkState { items: Vec::new(), completed: false }));
  let mut sink = StageLogic::new(vec![0], Vec::new());
  sink.set_in_handler(0, Box::new(RecordingSink(state.clone())));
  let mut interpreter =
    GraphInterpreter::new(vec![source_logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interpreter.init();
  interpreter.execute(100);
  (interpreter, adapter, state)
}

#[test]
fn output_stream_source_conserves_permits_and_drains_on_close() {
  let (mut interpreter, mut adapter, state) = setup(2);
  let counter = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(counter.clone());
  let mut cx = Context::from_waker(&waker);

  let a = ByteString::from_array(b"aa", 0, 2);
  let b = ByteString::from_array(b"bb", 0, 2);
  let c = ByteString::from_array(b"cc", 0, 2);

  let Poll::Ready(Ok(mut fb1)) = adapter.poll_send(&mut cx, &a) else {
    panic!("expected first send ready");
  };
  let Poll::Ready(Ok(mut fb2)) = adapter.poll_send(&mut cx, &b) else {
    panic!("expected second send ready");
  };
  assert!(matches!(adapter.poll_send(&mut cx, &c), Poll::Pending));

  interpreter.run_async_inputs(10, 100);
  assert!(matches!(Pin::new(&mut fb1).poll(&mut cx), Poll::Ready(Ok(()))));
  assert!(matches!(Pin::new(&mut fb2).poll(&mut cx), Poll::Ready(Ok(()))));

  // Pulling one element releases a permit and wakes the blocked writer.
  interpreter.with_stage_context(1, |scx| scx.pull(InletId::new(0)).unwrap());
  interpreter.execute(100);
  assert_eq!(counter.0.load(Ordering::SeqCst), 1);
  assert_eq!(state.lock().expect("sink").items, vec![a]);

  let Poll::Ready(Ok(mut fb3)) = adapter.poll_send(&mut cx, &c) else {
    panic!("expected third send ready");
  };
  let mut fb_close = adapter.close();
  interpreter.run_async_inputs(10, 100);
  assert!(matches!(Pin::new(&mut fb3).poll(&mut cx), Poll::Ready(Ok(()))));
  assert!(matches!(Pin::new(&mut fb_close).poll(&mut cx), Poll::Ready(Ok(()))));
  assert!(!state.lock().expect("sink").completed, "close must not truncate queued chunks");

  interpreter.with_stage_context(1, |scx| scx.pull(InletId::new(0)).unwrap());
  interpreter.execute(100);
  assert!(!state.lock().expect("sink").completed);
  interpreter.with_stage_context(1, |scx| scx.pull(InletId::new(0)).unwrap());
  interpreter.execute(100);
  assert_eq!(state.lock().expect("sink").items, vec![ByteString::from_array(b"aa", 0, 2), b, c]);
  assert!(state.lock().expect("sink").completed);

  // Subsequent writes after close fail with StreamDetachedError.
  let Poll::Ready(Err(err)) = adapter.poll_send(&mut cx, &ByteString::from_array(b"dd", 0, 2)) else {
    panic!("expected detached error");
  };
  assert!(err.downcast_ref::<StreamDetachedError>().is_some());
}

#[test]
fn abrupt_stop_wakes_blocked_writer_with_detached_error() {
  let (mut interpreter, mut adapter, _state) = setup(1);
  let counter = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(counter.clone());
  let mut cx = Context::from_waker(&waker);

  let chunk = ByteString::from_array(b"x", 0, 1);
  assert!(matches!(adapter.poll_send(&mut cx, &chunk), Poll::Ready(Ok(_))));
  assert!(matches!(adapter.poll_send(&mut cx, &chunk), Poll::Pending));

  interpreter.try_abort(StreamError::from_error(AbruptTerminationError::new("shutdown")));
  assert_eq!(counter.0.load(Ordering::SeqCst), 1);

  let Poll::Ready(Err(err)) = adapter.poll_send(&mut cx, &chunk) else {
    panic!("expected detached error after abort");
  };
  assert!(err.downcast_ref::<StreamDetachedError>().is_some());
}

/// The name under which a failure of the stage of `source` is logged, once `source` is materialized.
fn log_name_of(source: Source<ByteString, OutputStreamAdapter>) -> String {
  let graph = source.to_mat(Sink::ignore(), Keep::left).closed().expect("a closed graph");
  let (interpreter, _adapter) = graph.materialize(&MaterializationEnv::empty()).expect("the graph materializes");
  interpreter.stage(0).log_name()
}

// The stage takes the attributes it inherits as they are (`OutputStreamSourceStage.scala:40-44`). Its initial
// ones are already among them (`GraphStage.scala:78-86`), beneath those of the caller.
#[test]
fn a_name_of_the_caller_replaces_the_default_name_of_the_stage() {
  let source = || Source::from_stage("outputStreamSource", OutputStreamSourceStage::new());
  assert_eq!(log_name_of(source()), "outputStreamSource-outputStreamSource");
  assert_eq!(log_name_of(source().named("custom")), "outputStreamSource-custom");
}
