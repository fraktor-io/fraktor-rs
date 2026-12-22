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

//! Stage 1 port of Pekko v2.0.0 `SourceSpec.scala` (`Single Source`, lines 56-93)
//! and unified failure contract verification (`Err(StreamError)` + `ExecutionHost::catch`).

use std::env;
use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  attributes::StreamAttributes,
  boundary::Publisher,
  dsl::{Sink, Source},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  shape::InletId,
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::TestSubscriber;

/// Port of `SourceSpec.scala:56-64`: "Single Source must produce element".
use std::thread;
use std::time::Duration;
#[test]
fn single_source_must_produce_element() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let p = Source::single(1).run_with(&Sink::as_publisher(false), &mat);
  let c = TestSubscriber::manual_probe();
  p.subscribe(c.clone());
  let sub = c.expect_subscription();
  sub.request(1);
  c.expect_next(1);
  c.expect_complete();
}

/// Port of `SourceSpec.scala:78-93`: "Single Source must reject later subscriber".
#[test]
fn single_source_must_reject_later_subscriber() {
  let mat = StreamMaterializer::new(StreamAttributes::default());
  let p = Source::single(1).run_with(&Sink::as_publisher(false), &mat);
  let c1 = TestSubscriber::manual_probe();
  let c2 = TestSubscriber::manual_probe();
  p.subscribe(c1.clone());
  p.subscribe(c2.clone());

  let sub1 = c1.expect_subscription();
  let _sub2 = c2.expect_subscription();
  let err2 = c2.expect_error();
  assert!(err2.to_string().contains("only supports one subscriber"), "unexpected error: {err2}");

  sub1.request(1);
  c1.expect_next(1);
  c1.expect_complete();
}

/// Unified failure contract: handler returning `Err(StreamError)` fails the stage and downstream.
#[test]
fn handler_returning_stream_error_fails_downstream() {
  struct FailingOut;
  impl OutHandler for FailingOut {
    fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Err(StreamError::from_message("explicit-stream-error"))
    }
  }

  struct ObservingIn(Arc<AtomicBool>);
  impl InHandler for ObservingIn {
    fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
      assert!(error.to_string().contains("explicit-stream-error"));
      self.0.store(true, Ordering::SeqCst);
      Ok(())
    }
  }

  let observed = Arc::new(AtomicBool::new(false));
  let mut up = StageLogic::new(vec![], vec![0]);
  up.set_out_handler(0, Box::new(FailingOut));
  let mut down = StageLogic::new(vec![0], vec![]);
  down.set_in_handler(0, Box::new(ObservingIn(observed.clone())));

  let mut interp = GraphInterpreter::new(vec![up, down], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interp.init();
  interp.with_stage_context(1, |cx| cx.pull(InletId::new(0))).expect("active").expect("initial pull");
  interp.execute(8);
  assert!(observed.load(Ordering::SeqCst), "downstream must receive onUpstreamFailure");
}

/// Unified failure contract (std safety net): handler panic is caught via `ExecutionHost::catch`
/// and routed into the exact same `StreamError` failure channel.
#[test]
fn handler_panic_caught_by_execution_host_fails_downstream() {
  struct PanickingOut;
  impl OutHandler for PanickingOut {
    fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      panic!("handler-panic-safety-net");
    }
  }

  struct ObservingIn(Arc<AtomicBool>);
  impl InHandler for ObservingIn {
    fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
      assert!(error.to_string().contains("handler-panic-safety-net"), "unexpected error: {error}");
      self.0.store(true, Ordering::SeqCst);
      Ok(())
    }
  }

  let observed = Arc::new(AtomicBool::new(false));
  let mut up = StageLogic::new(vec![], vec![0]);
  up.set_out_handler(0, Box::new(PanickingOut));
  let mut down = StageLogic::new(vec![0], vec![]);
  down.set_in_handler(0, Box::new(ObservingIn(observed.clone())));

  let mut interp = GraphInterpreter::new(vec![up, down], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interp.init();
  interp.with_stage_context(1, |cx| cx.pull(InletId::new(0))).expect("active").expect("initial pull");
  interp.execute(8);
  assert!(observed.load(Ordering::SeqCst), "downstream must receive caught panic as StreamError");
}

/// Asynchronous producer on another thread is awaited cleanly by `TestSubscriber::to_strict`.
#[test]
fn test_subscriber_awaits_async_publisher_from_other_thread() {
  use fraktor_stream_testkit::testkit::{TestPublisher, TestSink};

  let mat = StreamMaterializer::new(StreamAttributes::default());
  let upstream = TestPublisher::<i32>::probe();
  let probe = Source::from_publisher(upstream.clone()).run_with(&TestSink::probe(), &mat);

  let producer = thread::spawn(move || {
    thread::sleep(dilated(Duration::from_millis(20)));
    upstream.send_next(10);
    upstream.send_next(20);
    upstream.send_complete();
  });

  assert_eq!(probe.to_strict(dilated(Duration::from_secs(3))), vec![10, 20]);
  producer.join().expect("producer thread completes");
}

/// Ownership transfer: `Sink::from_subscriber` retains the subscriber until stream termination
/// even when the caller drops its own `Arc<Subscriber>` and only drives the `Subscription`.
#[test]
fn sink_from_subscriber_delivers_after_caller_drops_subscriber_arc() {
  use std::sync::{mpsc, Mutex};

  use fraktor_stream_kernel::kernel::boundary::{Subscriber, Subscription};

  struct ForwardingSub {
    sub_tx: Mutex<Option<mpsc::Sender<Arc<dyn Subscription>>>>,
    elem_tx: mpsc::Sender<i32>,
    done: Arc<AtomicBool>,
  }

  impl Subscriber<i32> for ForwardingSub {
    fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
      if let Some(tx) = self.sub_tx.lock().unwrap().take() {
        let _ = tx.send(subscription);
      }
    }

    fn on_next(&self, element: i32) {
      let _ = self.elem_tx.send(element);
    }

    fn on_error(&self, error: StreamError) {
      panic!("unexpected error: {error}");
    }

    fn on_complete(&self) {
      self.done.store(true, Ordering::SeqCst);
    }
  }

  let mat = StreamMaterializer::new(StreamAttributes::default());
  let (sub_tx, sub_rx) = mpsc::channel();
  let (elem_tx, elem_rx) = mpsc::channel();
  let done = Arc::new(AtomicBool::new(false));
  let ephemeral: Arc<dyn Subscriber<i32>> =
    Arc::new(ForwardingSub { sub_tx: Mutex::new(Some(sub_tx)), elem_tx, done: done.clone() });
  let () = Source::single(99).run_with(&Sink::from_subscriber(ephemeral), &mat);

  let subscription = sub_rx.recv().expect("subscription received");
  subscription.request(1);
  assert_eq!(elem_rx.recv().expect("element delivered"), 99);
  assert!(done.load(Ordering::SeqCst), "completion delivered");
  assert_eq!(mat.retained_count(), 0, "completed boundary must be released from materializer");
}

/// `Source::from_publisher` retains an ephemeral `ActorOutputBoundary` until completion/cancel
/// and releases it from `StreamMaterializer` upon termination.
#[test]
fn source_from_publisher_retains_and_releases_ephemeral_boundary() {
  use fraktor_stream_kernel::kernel::boundary::ActorOutputBoundary;

  let mat = StreamMaterializer::new(StreamAttributes::default());
  let boundary = ActorOutputBoundary::<i32>::new();
  boundary.offer_upstream(7);
  boundary.complete_upstream();
  let weak_boundary = Arc::downgrade(&boundary);

  let probe = TestSubscriber::manual_probe();
  let () = Source::from_publisher(boundary).run_with(&Sink::from_subscriber(probe.clone()), &mat);
  assert_eq!(mat.retained_count(), 1);

  let sub = probe.expect_subscription();
  sub.request(1);
  probe.expect_next(7).expect_complete();
  assert_eq!(mat.retained_count(), 0, "completed from_publisher boundary must be released");
  drop(sub);
  drop(probe);
  assert!(weak_boundary.upgrade().is_none(), "released boundary must be freed without Arc cycle");
}

/// A rejected second subscriber on `Source::from_publisher` must not release the accepted first
/// subscriber's retained boundary.
#[test]
fn rejected_second_subscriber_on_from_publisher_keeps_first_alive() {
  use fraktor_stream_kernel::kernel::boundary::ActorOutputBoundary;

  let mat = StreamMaterializer::new(StreamAttributes::default());
  let boundary = ActorOutputBoundary::<i32>::new();
  boundary.offer_upstream(7);
  boundary.complete_upstream();
  let weak_boundary = Arc::downgrade(&boundary);

  let c1 = TestSubscriber::manual_probe();
  let c2 = TestSubscriber::manual_probe();
  let sink = Sink::from_materializer({
    let c1 = c1.clone();
    let c2 = c2.clone();
    move |publisher, _mat| {
      publisher.subscribe(c1.clone());
      publisher.subscribe(c2.clone());
    }
  });
  let () = Source::from_publisher(boundary).run_with(&sink, &mat);

  let sub1 = c1.expect_subscription();
  let sub2 = c2.expect_subscription();
  let _err2 = c2.expect_error();
  sub2.cancel();
  assert_eq!(mat.retained_count(), 1, "first subscriber's boundary must remain retained");

  sub1.request(1);
  c1.expect_next(7).expect_complete();
  assert_eq!(mat.retained_count(), 0);
  drop(sub1);
  drop(sub2);
  drop(c1);
  drop(c2);
  assert!(weak_boundary.upgrade().is_none());
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}
