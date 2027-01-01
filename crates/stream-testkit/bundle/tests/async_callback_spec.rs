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

//! Port of `stream-tests/.../impl/fusing/AsyncCallbackSpec.scala` (`getAsyncCallback`, #1893).
//!
//! Every case runs on a [`StreamMaterializer`], so an `ActorGraphInterpreter` runs the stage and gets the
//! events of the callbacks in its mailbox. A channel takes the place of the original's `TestProbe`.
//!
//! The cases that invoke a callback right after `run()` race with the start of the island in Pekko. Here their
//! system runs only while the test drives it, so those invocations always come before `preStart`.

extern crate fraktor_actor;

use std::{
  collections::BTreeSet,
  error::Error,
  fmt,
  future::Future,
  pin::pin,
  sync::{
    mpsc::{channel, Receiver, Sender, TryRecvError},
    Arc,
  },
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, setup::ActorSystemSetup};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::{StreamDetachedError, StreamError},
  graph_ops::GraphFragment,
  materializer::StreamMaterializer,
  operators::SourceStage,
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{
    callback::{AsyncCallback, AsyncFeedback},
    CreateContext, InHandler, OutHandler, StageContext, StageLogic,
  },
  stage_actor::StreamSupervisor,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, PublisherEvent, TestPublisher, TestSubscriber};

use super::{
  stage_blueprint::{await_some, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
/// `remainingOrDefault`.
const WAIT: Duration = Duration::from_secs(3);

/// `TE` (`Utils.scala:31`).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
  Started,
  Elem(i32),
  Message(String),
  Stopped,
}

#[derive(Debug, Clone)]
enum Msg {
  Text(String),
  Throw(Te),
  FailTheStage,
}

struct Reschedule {
  callback: AsyncCallback<Reschedule>,
  remaining: usize,
}

struct ReschedulingSource(usize);

impl SourceStage for ReschedulingSource {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    let callback = logic.async_callback(|cx: &mut StageContext<'_>, mut input: Reschedule| {
      if input.remaining == 1 {
        cx.complete(OutletId::new(0));
      } else {
        input.remaining -= 1;
        input.callback.clone().invoke(input);
      }
      Ok(())
    });
    callback.invoke(Reschedule { callback: callback.clone(), remaining: self.0 });
    Ok((logic, NotUsed))
  }
}

#[test]
fn linear_probe_leaves_rescheduled_async_inputs_for_the_next_observation() {
  let source = ReschedulingSource(100_001);
  let (mut probe, _) = LinearStreamProbe::<(), ()>::from_source_stage(&source, vec![], &Attributes::none());

  probe.expect_no_message();
  probe.expect_complete();
}

fn text(message: impl Into<String>) -> Msg {
  Msg::Text(message.into())
}

fn message(message: &str) -> Event {
  Event::Message(message.to_owned())
}

/// `probe ! event`, which is lost when the test has ended.
fn tell<T>(probe: &Sender<T>, event: T) {
  drop(probe.send(event));
}

/// `probe.receiveOne(remainingOrDefault)`.
fn receive<T>(probe: &Receiver<T>) -> T {
  probe.recv_timeout(dilated(WAIT)).expect("the probe gets a message")
}

/// `probe.expectMsg(expected)`: the next message, so an unexpected one in front of it fails the test.
#[track_caller]
fn expect_msg(probe: &Receiver<Event>, expected: Event) {
  assert_eq!(receive(probe), expected);
}

/// `feedback.futureValue`.
fn future_value(feedback: &AsyncFeedback) -> Result<(), StreamError> {
  await_some("the feedback", || feedback.value())
}

#[track_caller]
fn assert_done(feedback: &AsyncFeedback) {
  future_value(feedback).expect("Done");
}

#[track_caller]
fn assert_detached(feedback: &AsyncFeedback) {
  let error = future_value(feedback).expect_err("the stage has stopped");
  assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "{error:?}");
}

/// `in.expectCancellation()`, which skips the requests in front of it.
fn expect_cancellation(publisher: &TestPublisher<i32>) {
  while publisher.expect_event() != PublisherEvent::CancelSubscription {}
}

struct PassThrough(Sender<Event>);

impl InHandler for PassThrough {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let n: i32 = cx.grab(IN)?;
    tell(&self.0, Event::Elem(n));
    cx.push(OUT, n).map_err(StreamError::from_protocol)
  }
}

impl OutHandler for PassThrough {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

/// `AsyncCallbackGraphStage` with `early`, which runs while the logic is created
/// (`AsyncCallbackSpec.scala:41-82`).
fn callback_stage_with(
  probe: Sender<Event>,
  early: impl Fn(&AsyncCallback<Msg>) + Send + Sync + 'static,
) -> Flow<i32, i32, AsyncCallback<Msg>> {
  let shape = |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0));
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new((1, 1), shape, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    let received = probe.clone();
    let callback = logic.async_callback(move |cx: &mut StageContext<'_>, msg: Msg| match msg {
      | Msg::Throw(error) => Err(StreamError::from_error(error)),
      | Msg::FailTheStage => {
        cx.fail_stage(StreamError::from_message("failing the stage"));
        Ok(())
      },
      | Msg::Text(anything_else) => {
        tell(&received, Event::Message(anything_else));
        Ok(())
      },
    });
    early(&callback);
    let started = probe.clone();
    logic.set_pre_start(move |_| {
      tell(&started, Event::Started);
      Ok(())
    });
    let stopped = probe.clone();
    logic.set_post_stop(move || tell(&stopped, Event::Stopped));
    logic.set_in_handler(0, Box::new(PassThrough(probe.clone())));
    logic.set_out_handler(0, Box::new(PassThrough(probe.clone())));
    Ok((logic, callback))
  })))
}

fn callback_stage(probe: Sender<Event>) -> Flow<i32, i32, AsyncCallback<Msg>> {
  callback_stage_with(probe, |_| {})
}

/// `Source.fromPublisher(in).viaMat(stage)(Keep.right).to(sink).run()`.
fn run<M: Send + 'static>(
  publisher: &Arc<TestPublisher<i32>>,
  stage: Flow<i32, i32, AsyncCallback<Msg>>,
  sink: Sink<i32, M>,
  materializer: &StreamMaterializer,
) -> AsyncCallback<Msg> {
  let source = Source::from_publisher(publisher.clone());
  source.via_mat(stage, Keep::right).to(sink).run(materializer).expect("the stream runs")
}

/// A system whose actors take their turns only in `run_until_idle`, so an island does not start before.
fn driven_by_hand() -> (ActorSystem, StreamMaterializer) {
  let setup = ActorSystemSetup::empty();
  let mut system = ActorSystem::with_setup("AsyncCallbackSpec", Arc::new(ChannelBoundary::new()), setup);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  system.run_until_idle();
  (system, StreamMaterializer::defaults().with_supervisor(&supervisor))
}

/// `AsyncCallbackSpec.scala:86-110`.
#[test]
fn the_support_for_async_callbacks_must_invoke_without_feedback_happy_path() {
  let system = StreamSystem::start();
  let (test_actor, probe) = channel();
  let (publisher, out) = (TestPublisher::probe(), TestSubscriber::probe());
  let callback = run(&publisher, callback_stage(test_actor), Sink::from_subscriber(out.clone()), &system);

  expect_msg(&probe, Event::Started);
  out.request(1);
  publisher.expect_request();

  for n in 0..=10 {
    let msg = format!("whatever{n}");
    callback.invoke(text(msg.clone()));
    expect_msg(&probe, Event::Message(msg));
  }

  publisher.send_complete();
  out.expect_complete();

  expect_msg(&probe, Event::Stopped);
}

/// `AsyncCallbackSpec.scala:112-143`.
#[test]
fn the_support_for_async_callbacks_must_invoke_with_feedback_happy_path() {
  let system = StreamSystem::start();
  let (test_actor, probe) = channel();
  let (publisher, out) = (TestPublisher::probe(), TestSubscriber::probe());
  let callback = run(&publisher, callback_stage(test_actor), Sink::from_subscriber(out.clone()), &system);

  expect_msg(&probe, Event::Started);
  out.request(1);
  publisher.expect_request();

  for n in 0..=10 {
    let msg = format!("whatever{n}");
    let feedback = callback.invoke_with_feedback(text(msg.clone()));
    expect_msg(&probe, Event::Message(msg));
    assert_done(&feedback);
  }

  // `invokeWithFeedbackCompletionStage` (`:133-137`): the feedback is a `Future` of the language too.
  let mut completion_stage = pin!(callback.invoke_with_feedback(text("whatever")));
  expect_msg(&probe, message("whatever"));
  let outcome =
    await_some("the future", || match completion_stage.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
      | Poll::Ready(outcome) => Some(outcome),
      | Poll::Pending => None,
    });
  outcome.expect("Done");

  publisher.send_complete();
  out.expect_complete();

  expect_msg(&probe, Event::Stopped);
}

/// `AsyncCallbackSpec.scala:145-154`.
#[test]
fn the_support_for_async_callbacks_must_fail_the_feedback_future_if_stage_is_stopped() {
  let system = StreamSystem::start();
  let (test_actor, probe) = channel();
  let stream = Source::empty().via_mat(callback_stage(test_actor), Keep::right).to(Sink::ignore());
  let callback = stream.run(&system).expect("the stream runs");

  expect_msg(&probe, Event::Started);
  expect_msg(&probe, Event::Stopped);

  let feedback = callback.invoke_with_feedback(text("whatever"));
  assert_detached(&feedback);
}

/// `AsyncCallbackSpec.scala:156-175`.
#[test]
fn the_support_for_async_callbacks_must_invoke_early() {
  let (mut system, materializer) = driven_by_hand();
  let (test_actor, probe) = channel();
  let publisher = TestPublisher::probe();
  let stage = callback_stage_with(test_actor, |callback| callback.invoke(text("early")));
  let callback = run(&publisher, stage, Sink::ignore(), &materializer);

  // and deliver in order
  callback.invoke(text("later"));

  assert_eq!(probe.try_recv(), Err(TryRecvError::Empty), "the island has not started");
  system.run_until_idle();
  expect_msg(&probe, Event::Started);
  expect_msg(&probe, message("early"));
  expect_msg(&probe, message("later"));

  publisher.send_complete();
  system.run_until_idle();
  expect_msg(&probe, Event::Stopped);
}

/// `AsyncCallbackSpec.scala:177-202`.
#[test]
fn the_support_for_async_callbacks_must_invoke_with_feedback_early() {
  let (mut system, materializer) = driven_by_hand();
  let (test_actor, probe) = channel();
  let (early_promise, early_feedback) = channel();
  let publisher = TestPublisher::probe();
  let stage = callback_stage_with(test_actor, move |callback| {
    early_promise.send(callback.invoke_with_feedback(text("early"))).expect("the test listens");
  });
  let callback = run(&publisher, stage, Sink::ignore(), &materializer);

  // and deliver in order
  let later_feedback = callback.invoke_with_feedback(text("later"));
  let early_feedback = receive(&early_feedback);

  assert_eq!(probe.try_recv(), Err(TryRecvError::Empty), "the island has not started");
  assert!(early_feedback.value().is_none() && later_feedback.value().is_none(), "the feedback waits for the stage");
  system.run_until_idle();
  expect_msg(&probe, Event::Started);
  expect_msg(&probe, message("early"));
  assert_done(&early_feedback);

  expect_msg(&probe, message("later"));
  assert_done(&later_feedback);

  publisher.send_complete();
  system.run_until_idle();
  expect_msg(&probe, Event::Stopped);
}

/// `AsyncCallbackSpec.scala:204-223`. At least one of the threads invokes the callback before the island starts,
/// and the others race with the island.
#[test]
fn the_support_for_async_callbacks_must_accept_concurrent_input() {
  const INPUTS: usize = 100;
  let (mut system, materializer) = driven_by_hand();
  let (test_actor, probe) = channel();
  let publisher = TestPublisher::probe();
  let callback = run(&publisher, callback_stage(test_actor), Sink::ignore(), &materializer);

  let (invoked, invocations) = channel();
  for n in 1..=INPUTS {
    let (callback, invoked) = (callback.clone(), invoked.clone());
    thread::spawn(move || invoked.send(callback.invoke_with_feedback(text(n.to_string()))));
  }
  let mut feedbacks = vec![receive(&invocations)];
  assert_eq!(probe.try_recv(), Err(TryRecvError::Empty), "the island has not started");
  while feedbacks.len() < INPUTS {
    system.run_until_idle();
    feedbacks.push(receive(&invocations));
  }
  system.run_until_idle();

  expect_msg(&probe, Event::Started);
  feedbacks.iter().for_each(assert_done);
  let received: BTreeSet<String> = (0..INPUTS)
    .map(|_| match receive(&probe) {
      | Event::Message(message) => message,
      | other => panic!("expected a message of a callback, got {other:?}"),
    })
    .collect();
  assert_eq!(received.len(), INPUTS);

  publisher.send_complete();
  system.run_until_idle();
  expect_msg(&probe, Event::Stopped);
}

/// `AsyncCallbackSpec.scala:225-241`.
#[test]
fn the_support_for_async_callbacks_must_fail_the_feedback_if_the_handler_throws() {
  let system = StreamSystem::start();
  let (test_actor, probe) = channel();
  let publisher = TestPublisher::probe();
  let callback = run(&publisher, callback_stage(test_actor), Sink::ignore(), &system);

  expect_msg(&probe, Event::Started);
  assert_done(&callback.invoke_with_feedback(text("happy-case")));
  expect_msg(&probe, message("happy-case"));

  let feedback = callback.invoke_with_feedback(Msg::Throw(Te("oh my gosh, whale of a wash!")));
  let failure = future_value(&feedback).expect_err("the handler throws");
  assert_eq!(failure.downcast_ref::<Te>(), Some(&Te("oh my gosh, whale of a wash!")), "{failure:?}");
  assert_eq!(failure.to_string(), "oh my gosh, whale of a wash!");

  expect_cancellation(&publisher);
}

/// `AsyncCallbackSpec.scala:243-253`.
#[test]
fn the_support_for_async_callbacks_must_fail_the_feedback_if_the_handler_fails_the_stage() {
  let system = StreamSystem::start();
  let (test_actor, probe) = channel();
  let stream = Source::empty().via_mat(callback_stage(test_actor), Keep::right).to(Sink::ignore());
  let callback = stream.run(&system).expect("the stream runs");

  expect_msg(&probe, Event::Started);
  expect_msg(&probe, Event::Stopped);

  let feedback = callback.invoke_with_feedback(Msg::FailTheStage);
  assert_detached(&feedback);
}

/// `def onPull(): Unit = ()`.
struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `ManyAsyncCallbacksStage`: a source with eleven callbacks (`AsyncCallbackSpec.scala:258-272`).
fn many_async_callbacks(probe: Sender<String>) -> Source<String, Vec<AsyncCallback<String>>> {
  let shape = |stage| Outlet::new(stage, 0);
  Source::from_graph(GraphFragment::from_stage(StageBlueprint::new((0, 1), shape, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    let callbacks = (0..=10)
      .map(|_| {
        let probe = probe.clone();
        logic.async_callback(move |_: &mut StageContext<'_>, msg: String| {
          tell(&probe, msg);
          Ok(())
        })
      })
      .collect();
    logic.set_out_handler(0, Box::new(Silent));
    Ok((logic, callbacks))
  })))
}

/// `AsyncCallbackSpec.scala:255-303`.
#[test]
fn the_support_for_async_callbacks_must_behave_with_multiple_async_callbacks() {
  let system = StreamSystem::start();
  let (test_actor, acb_probe) = channel();
  let out = TestSubscriber::probe();
  let acbs =
    many_async_callbacks(test_actor).to(Sink::from_subscriber(out.clone())).run(&system).expect("the stream runs");

  let happy_path: Vec<_> =
    acbs.iter().cloned().map(|acb| thread::spawn(move || acb.invoke_with_feedback("bö".to_owned()))).collect();
  for invoker in happy_path {
    assert_done(&invoker.join().expect("invoker"));
  }

  for _ in 0..=10 {
    assert_eq!(receive(&acb_probe), "bö");
  }
  assert_eq!(acb_probe.try_recv(), Err(TryRecvError::Empty), "one message for each callback");

  let (half, other_half) = acbs.split_at(4);
  let invoke = |acb: &AsyncCallback<String>| acb.invoke_with_feedback("ba".to_owned());
  let mut unhappy_path: Vec<AsyncFeedback> = half.iter().map(invoke).collect();
  out.cancel(); // cancel in the middle
  unhappy_path.extend(other_half.iter().map(invoke));

  // all futures should either be completed or failed with StreamDetachedException
  for feedback in &unhappy_path {
    if let Err(error) = future_value(feedback) {
      assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "{error:?}");
    }
  }
}
