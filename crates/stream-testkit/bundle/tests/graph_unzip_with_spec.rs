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

//! Port of `stream-tests/.../scaladsl/GraphUnzipWithSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use std::{
  sync::{
    mpsc::{channel, Receiver},
    Arc, Mutex,
  },
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::logging::{Error as ErrorLog, LogEvent},
  event::EventClass,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::Publisher,
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  flow_control::{monitor::WatchTerminationFlow, KillSwitch, KillSwitches, UniqueKillSwitch},
  graph_ops::{zip_unzip::tuple_junction::UnzipWith, GraphDsl, GraphFlow, TypedFlow},
  operators::{BufferStage, OverflowStrategy},
  shape::Outlet,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSubscriber};

use super::{
  junction_streams::{
    connect_probe, connect_publisher, connect_source, expect_subscription_and_complete, expect_subscription_and_error,
    run_closed, ArithmeticError, EndingPublisher,
  },
  stage_blueprint::await_some,
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
  two_streams::{completed, soon_to_complete},
};

const WAIT: Duration = Duration::from_secs(3);
const QUIET: Duration = Duration::from_millis(100);

/// `pekko.stream.materializer.initial-input-buffer-size = 2` (`GraphUnzipWithSpec.scala:35-37`).
fn materializer() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `f` (`GraphUnzipWithSpec.scala:52`).
fn doubled() -> UnzipWith<i32, (i32, String)> {
  UnzipWith::new(|b| (b + b, format!("{b} + {b}")))
}

fn divided() -> UnzipWith<i32, (i32, String)> {
  UnzipWith::try_new(|b| Ok::<_, ArithmeticError>((ArithmeticError::divide(1, b)?, format!("1 / {b}"))))
}

/// `outlet ~> Sink.fromSubscriber(TestSubscriber.manualProbe[T]())`.
fn probed<T: Send + 'static>(b: &mut GraphDsl, outlet: Outlet<T>) -> Arc<TestSubscriber<T>> {
  let probe = TestSubscriber::manual_probe();
  connect_probe(b, outlet, &probe);
  probe
}

/// `outlet ~> Flow[T].buffer(size, OverflowStrategy.backpressure)`.
fn buffered<T: Send + 'static>(b: &mut GraphDsl, outlet: Outlet<T>, size: u32) -> Outlet<T> {
  let buffer = b.add(TypedFlow::new(BufferStage::<T>::new(size, OverflowStrategy::Backpressure)));
  b.connect(outlet, buffer.inlet()).expect("the outlet is free");
  buffer.outlet()
}

type Probes = (Arc<TestSubscriber<i32>>, Arc<TestSubscriber<String>>);

/// `setup` (`GraphUnzipWithSpec.scala:64-81`).
fn setup(mat: &StreamSystem, publisher: Arc<dyn Publisher<i32>>) -> Probes {
  let probes = (TestSubscriber::probe(), TestSubscriber::probe());
  let mut b = GraphDsl::new();
  let unzip = b.add(doubled());
  let (left, right) = unzip.outlets();
  connect_publisher(&mut b, publisher, unzip.inlet());
  connect_probe(&mut b, left, &probes.0);
  connect_probe(&mut b, right, &probes.1);
  run_closed(b, mat);
  probes
}

/// `validateSubscriptionAndComplete` (`GraphUnzipWithSpec.scala:83-86`).
fn assert_completes(publisher: Arc<dyn Publisher<i32>>) {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let (left, right) = setup(&mat, publisher);
    expect_subscription_and_complete(&left);
    expect_subscription_and_complete(&right);
  });
}

/// `validateSubscriptionAndError` (`GraphUnzipWithSpec.scala:88-91`).
fn assert_fails(publisher: fn(Option<StreamError>) -> EndingPublisher) {
  let mat = materializer();
  let test_exception = StreamError::from_message("test");
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let (left, right) = setup(&mat, Arc::new(publisher(Some(test_exception.clone()))));
    expect_subscription_and_error(&left, &test_exception);
    expect_subscription_and_error(&right, &test_exception);
  });
}

/// `GraphUnzipWithSpec.scala:93-96`.
#[test]
fn work_with_immediately_completed_publisher() {
  assert_completes(completed());
}

/// `GraphUnzipWithSpec.scala:98-101`.
#[test]
fn work_with_delayed_completed_publisher() {
  assert_completes(soon_to_complete());
}

/// `GraphUnzipWithSpec.scala:103-106`.
#[test]
fn work_with_two_immediately_failed_publishers() {
  assert_fails(EndingPublisher::Immediate);
}

/// `GraphUnzipWithSpec.scala:108-111`.
#[test]
fn work_with_two_delayed_failed_publishers() {
  assert_fails(EndingPublisher::OnRequest);
}

/// `GraphUnzipWithSpec.scala:113-160`.
#[test]
fn work_in_the_happy_case() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let mut b = GraphDsl::new();
    let unzip = b.add(doubled());
    let (left, right) = unzip.outlets();
    connect_source(&mut b, &Source::from_vec(vec![1, 2, 3, 4]), unzip.inlet());
    let left = buffered(&mut b, left, 4);
    let left_probe = probed(&mut b, left);
    let right = buffered(&mut b, right, 4);
    let right_probe = probed(&mut b, right);
    run_closed(b, &mat);

    let left_subscription = left_probe.expect_subscription();
    let right_subscription = right_probe.expect_subscription();

    left_subscription.request(2).expect("request");
    right_subscription.request(1).expect("request");
    left_probe.expect_next(2);
    left_probe.expect_next(4);
    assert!(left_probe.receive_within(QUIET).is_empty());
    right_probe.expect_next("1 + 1".into());
    assert!(right_probe.receive_within(QUIET).is_empty());

    left_subscription.request(1).expect("request");
    right_subscription.request(2).expect("request");
    left_probe.expect_next(6);
    assert!(left_probe.receive_within(QUIET).is_empty());
    right_probe.expect_next("2 + 2".into());
    right_probe.expect_next("3 + 3".into());
    assert!(right_probe.receive_within(QUIET).is_empty());

    left_subscription.request(1).expect("request");
    right_subscription.request(1).expect("request");
    left_probe.expect_next(8);
    right_probe.expect_next("4 + 4".into());
    left_probe.expect_complete();
    right_probe.expect_complete();
  });
}

/// The errors that a system logs with an [`ArithmeticError`] as their cause.
struct ArithmeticErrorLogs(Arc<Mutex<usize>>);

impl ArithmeticErrorLogs {
  fn attach(streams: &mut StreamSystem) -> Self {
    let system = streams.actors();
    let count: Arc<Mutex<usize>> = Arc::default();
    let sink = count.clone();
    let listener = system.function_ref("errorLogs", move |_sender, message| {
      let cause = message.downcast_ref::<ErrorLog>().and_then(LogEvent::cause_name);
      if cause.is_some_and(|cause| cause.contains("ArithmeticError")) {
        *sink.lock().expect("logs") += 1;
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<ErrorLog>());
    Self(count)
  }

  fn count(&self) -> usize {
    *self.0.lock().expect("logs")
  }

  /// `EventFilter[ArithmeticException](occurrences = 1).intercept`
  fn await_one(&self, streams: &mut StreamSystem) {
    let deadline = Instant::now() + dilated(WAIT);
    while self.count() == 0 {
      assert!(Instant::now() < deadline, "no ArithmeticError was logged");
      streams.actors().run_until_idle();
      sleep(dilated(Duration::from_millis(2)));
    }
  }
}

/// `GraphUnzipWithSpec.scala:162-208`.
#[test]
fn work_in_the_sad_case() {
  let mut mat = materializer();
  let logs = ArithmeticErrorLogs::attach(&mut mat);
  let mut b = GraphDsl::new();
  let unzip = b.add(divided());
  let (left, right) = unzip.outlets();
  connect_source(&mut b, &Source::from_vec(vec![-2, -1, 0, 1, 2]), unzip.inlet());
  let left_probe = probed(&mut b, left);
  let right_probe = probed(&mut b, right);
  let graph = RunnableGraph::from_graph(b.build_closed().expect("the graph is closed"));
  let one_element = Attributes::input_buffer(1, 1).expect("a valid buffer");
  graph.with_attributes(one_element).run(&mat).expect("the stream runs");

  let left_subscription = left_probe.expect_subscription();
  let right_subscription = right_probe.expect_subscription();
  let request_from_both = || {
    left_subscription.request(1).expect("request");
    right_subscription.request(1).expect("request");
  };

  request_from_both();
  left_probe.expect_next(1 / -2);
  right_probe.expect_next("1 / -2".into());

  request_from_both();
  left_probe.expect_next(1 / -1);
  right_probe.expect_next("1 / -1".into());

  request_from_both();
  logs.await_one(&mut mat);

  ArithmeticError::assert_is(&left_probe.expect_error());
  right_probe.expect_error();
  assert!(left_probe.receive_within(QUIET).is_empty());
  assert!(right_probe.receive_within(QUIET).is_empty());
  assert_eq!(logs.count(), 1);
  StreamTestKit::assert_all_stages_stopped(&mat, || {});
}

/// `killSwitchFlow ~> Sink.ignore` (`GraphUnzipWithSpec.scala:226-231`).
fn connect_kill_switch<T: Send + 'static>(b: &mut GraphDsl, outlet: Outlet<T>) -> Receiver<UniqueKillSwitch> {
  let (sender, receiver) = channel();
  let flow =
    Flow::from_graph(GraphFlow::from_flow_stage(KillSwitches::single::<T>())).map_materialized_value(move |switch| {
      sender.send(switch).expect("the test waits for the switch");
      NotUsed
    });
  let (sink, mat) = flow.to_mat(Sink::ignore(), Keep::left).graph().add_to(b).expect("the sink joins the graph");
  b.discard(mat).expect("the sink belongs to the graph");
  b.connect(outlet, sink).expect("the outlet is free");
  receiver
}

/// `GraphUnzipWithSpec.scala:210-242`.
#[test]
fn propagate_last_downstream_cancellation_cause_once_all_downstreams_have_cancelled() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let (sender, terminations) = channel();
    let source = Source::maybe()
      .via_mat(Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new())), Keep::right)
      .map_materialized_value(move |termination| {
        sender.send(termination).expect("the test waits for the future");
        NotUsed
      });
    let mut b = GraphDsl::new();
    let unzip = b.add(divided());
    let (left, right) = unzip.outlets();
    connect_source(&mut b, &source, unzip.inlet());
    let switches = [connect_kill_switch(&mut b, left), connect_kill_switch(&mut b, right)];
    run_closed(b, &mat);

    let termination = terminations.recv_timeout(dilated(WAIT)).expect("the watched termination");
    let boom = StreamError::from_message("Boom");
    for switch in switches.map(|switch| switch.recv_timeout(dilated(WAIT)).expect("the kill switch")) {
      switch.abort(boom.clone());
    }
    let error = await_some("the watched termination", || termination.value()).expect_err("the stream fails");
    assert!(error.same_instance(&boom), "unexpected error: {error}");
  });
}

struct Person {
  name: &'static str,
  surname: &'static str,
  int: i32,
}

/// `GraphUnzipWithSpec.scala:244-280`.
#[test]
fn unzip_with_expanded_person_unapply_3_outputs() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let mut b = GraphDsl::new();
    let unzip = b.add(UnzipWith::new(|a: Person| (a.name, a.surname, a.int)));
    let person =
      Source::single(()).via(Flow::from_function(|()| Person { name: "Caplin", surname: "Capybara", int: 3 }));
    connect_source(&mut b, &person, unzip.inlet());
    let (name, surname, int) = unzip.outlets();
    let (probe0, probe1, probe2) = (probed(&mut b, name), probed(&mut b, surname), probed(&mut b, int));
    run_closed(b, &mat);

    let subscriptions = [probe0.expect_subscription(), probe1.expect_subscription(), probe2.expect_subscription()];
    for subscription in subscriptions {
      subscription.request(1).expect("request");
    }
    probe0.expect_next("Caplin");
    probe1.expect_next("Capybara");
    probe2.expect_next(3);
    probe0.expect_complete();
    probe1.expect_complete();
    probe2.expect_complete();
  });
}

/// Odd output ports are `Int`, even ones are `String`.
type Outputs22 = (
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
  i32,
  String,
);

fn split22(a: Vec<i32>) -> Outputs22 {
  let text = |index: usize| a[index].to_string();
  (
    a[0],
    text(0),
    a[1],
    text(1),
    a[2],
    text(2),
    a[3],
    text(3),
    a[4],
    text(4),
    a[5],
    text(5),
    a[6],
    text(6),
    a[7],
    text(7),
    a[8],
    text(8),
    a[9],
    text(9),
    a[10],
    text(10),
  )
}

/// `createSink(outlet)`: a buffer in front of a probe that never asks.
fn connect_idle<T: Send + 'static>(b: &mut GraphDsl, outlet: Outlet<T>) {
  let outlet = buffered(b, outlet, 1);
  probed(b, outlet);
}

/// `GraphUnzipWithSpec.scala:282-373`.
#[test]
fn work_with_up_to_22_outputs() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let mut b = GraphDsl::new();
    let unzip = b.add(UnzipWith::new(split22));
    connect_source(&mut b, &Source::single((0..=21).collect()), unzip.inlet());
    let o = unzip.outlets();
    let ints = (probed(&mut b, o.0), probed(&mut b, o.10));
    let texts = (probed(&mut b, o.5), probed(&mut b, o.15), probed(&mut b, o.21));
    for outlet in [o.2, o.4, o.6, o.8, o.12, o.14, o.16, o.18, o.20] {
      connect_idle(&mut b, outlet);
    }
    for outlet in [o.1, o.3, o.7, o.9, o.11, o.13, o.17, o.19] {
      connect_idle(&mut b, outlet);
    }
    run_closed(b, &mat);

    for probe in [&ints.0, &ints.1] {
      probe.expect_subscription().request(1).expect("request");
    }
    for probe in [&texts.0, &texts.1, &texts.2] {
      probe.expect_subscription().request(1).expect("request");
    }
    ints.0.expect_next(0);
    texts.0.expect_next("2".into());
    ints.1.expect_next(5);
    texts.1.expect_next("7".into());
    texts.2.expect_next("10".into());
    for probe in [&ints.0, &ints.1] {
      probe.expect_complete();
    }
    for probe in [&texts.0, &texts.1, &texts.2] {
      probe.expect_complete();
    }
    // The buffers in front of the idle probes keep their element, so `StreamSpec` stops all streams before it
    // looks for stages that are left (`StreamSpec.scala:65-68`).
    mat.shutdown();
  });
}
