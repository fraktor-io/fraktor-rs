// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/fusing/ActorGraphInterpreterSpec.scala` (#1888).

extern crate fraktor_actor;

use std::{
  error,
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{Error, LogEvent},
    supervision::ActorError,
    Actor, ActorContext, Props, Terminated,
  },
  event::EventClass,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::{AbruptTerminationError, StreamError},
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  graph_ops::{
    junction::{Broadcast, Merge},
    zip_unzip::FanOutShape2,
    BidiFlow, GraphDsl, GraphFlow, GraphFragment,
  },
  operators::{
    flatten::{FlattenStage, FlattenSubSource},
    SinkStage,
  },
  shape::{BidiShape, FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::{StreamSupervisorCommand, StreamSupervisorReply},
  substream::sink::SubSink,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, SubscriberEvent, TestPublisher, TestSubscriber};

use super::{
  restart_streams::Te,
  stage_blueprint::{await_seq, await_some, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const WAIT: Duration = Duration::from_secs(3);

/// Pushes what arrives at its inlet to `to`, and completes only `to`.
struct PushTo(OutletId, InletId);

impl InHandler for PushTo {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: i32 = cx.grab(self.1)?;
    cx.push(self.0, element).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete(self.0);
    Ok(())
  }
}

/// Hands the demand and the cancellation of its outlet to `from`.
struct PullFrom(InletId);

impl OutHandler for PullFrom {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(self.0).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(self.0, cause);
    Ok(())
  }
}

/// A bidi stage that connects inlet `n` with outlet `outlets[n]`.
fn bidi(outlets: [usize; 2]) -> BidiFlow<i32, i32, i32, i32, NotUsed> {
  GraphFragment::from_stage(StageBlueprint::new(
    (2, 2),
    |stage| {
      let flow = |port| FlowShape::new(Inlet::new(stage, port), Outlet::new(stage, port));
      BidiShape::new(flow(0), flow(1))
    },
    move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      for (inlet, outlet) in outlets.into_iter().enumerate() {
        logic.set_in_handler(inlet, Box::new(PushTo(OutletId::new(outlet), InletId::new(inlet))));
        logic.set_out_handler(outlet, Box::new(PullFrom(InletId::new(inlet))));
      }
      Ok((logic, NotUsed))
    },
  ))
}

/// Watches actors and passes on the answers of the stream supervisor, as `testActor` does.
struct TestActor {
  children: Sender<Vec<ActorRef>>,
  terminated: Sender<ActorRef>,
}

struct Watch(ActorRef);

impl Actor for TestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Watch(target)) = message.downcast_ref::<Watch>() {
      context.watch(target)?;
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated.send(terminated.target().clone()).map_err(ActorError::custom)?;
    } else if let Some(StreamSupervisorReply::Children(children)) = message.downcast_ref::<StreamSupervisorReply>() {
      self.children.send(children.clone()).map_err(ActorError::custom)?;
    }
    Ok(())
  }
}

/// The `testActor` of a spec with what it received.
struct TestProbe {
  actor: ActorRef,
  children: Receiver<Vec<ActorRef>>,
  terminated: Receiver<ActorRef>,
}

impl TestProbe {
  fn start(system: &mut StreamSystem) -> Self {
    let ((children_tx, children), (terminated_tx, terminated)) = (channel(), channel());
    let props = Props::new(move || TestActor { children: children_tx.clone(), terminated: terminated_tx.clone() });
    Self { actor: system.actors().actor_of(props), children, terminated }
  }

  /// `mat.supervisor.tell(StreamSupervisor.GetChildren, testActor)` and its answer.
  fn children_of(&self, system: &StreamSystem) -> Vec<ActorRef> {
    let supervisor = system.supervisor().expect("a supervised materializer").actor_ref();
    supervisor.tell(StreamSupervisorCommand::GetChildren, self.actor.clone());
    self.children.recv_timeout(dilated(WAIT)).expect("the children of the supervisor")
  }

  /// Asks until the supervisor has no children, as `assertNoChildren` does (`StreamTestKit.scala:74-96`).
  ///
  /// One answer is not enough after `expect_terminated`. A watcher can hear of the end of a child
  /// before the supervisor has handled it (`FaultHandling.scala:261-266`, `Mailbox.scala:262-292`).
  fn await_no_children(&self, system: &StreamSystem) {
    await_some("the supervisor to have no children", || self.children_of(system).is_empty().then_some(()));
  }

  fn watch(&self, target: &ActorRef) {
    self.actor.tell(Watch(target.clone()), self.actor.no_sender());
  }

  fn expect_terminated(&self, target: &ActorRef) {
    assert_eq!(&self.terminated.recv_timeout(dilated(WAIT)).expect("the actor terminates"), target);
  }
}

/// Materializes each inner source in the actor of the outer stream, as `flatMapConcat` does.
struct FuseInner<Out, Mat>(Arc<dyn Fn(Out) -> Source<i32, Mat> + Send + Sync>);

impl<Out: Send + 'static, Mat: Send + 'static> InHandler for FuseInner<Out, Mat> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = (self.0)(cx.grab(IN)?);
    let host = cx.sub_fusing_materializer().expect("the stage runs in an actor").clone();
    let inner: FlattenSubSource<i32> = Box::new(move |sink: SubSink<i32>| {
      let mut builder = GraphDsl::new();
      let (outlet, _) = source.graph().add_to(&mut builder).expect("inner source");
      let inlet = builder.add(StageBlueprint::new(
        (1, 0),
        |stage| Inlet::<i32>::new(stage, 0),
        move |ins, _, cx| sink.create_logic_and_materialized_value(ins[0], cx),
      ));
      builder.connect(outlet, inlet).expect("inner source to the outer stream");
      host.materialize_graph(&builder.build_closed().expect("closed graph")).map(drop)
    });
    cx.push(OUT, inner).map_err(StreamError::from_protocol)
  }
}

fn flat_map_concat<T: Send + 'static, Mat: Send + 'static>(
  create: impl Fn(T) -> Source<i32, Mat> + Send + Sync + 'static,
) -> Flow<T, i32, NotUsed> {
  let create: Arc<dyn Fn(T) -> Source<i32, Mat> + Send + Sync> = Arc::new(create);
  let fuse = StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::<FlattenSubSource<i32>>::new(stage, 0)),
    move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_in_handler(0, Box::new(FuseInner(create.clone())));
      logic.set_out_handler(0, Box::new(PullFrom(IN)));
      Ok((logic, NotUsed))
    },
  );
  Flow::from_graph(GraphFragment::from_stage(fuse)).via_stage(FlattenStage::concat(NonZeroUsize::MIN))
}

fn one_to(end: i32) -> Source<i32> {
  Source::from_vec((1..=end).collect())
}

/// `ActorGraphInterpreterSpec.scala:46-51`.
#[test]
fn be_able_to_interpret_a_simple_identity_graph_stage() {
  let identity = Flow::from_graph(GraphFlow::identity());
  assert_eq!(await_seq(&one_to(100).via(identity), &StreamSystem::start()), (1..=100).collect::<Vec<_>>());
}

/// `ActorGraphInterpreterSpec.scala:53-59`.
#[test]
fn be_able_to_reuse_a_simple_identity_graph_stage() {
  let identity = Flow::from_graph(GraphFlow::identity());
  let source = one_to(100).via(identity.clone()).via(identity.clone()).via(identity);
  assert_eq!(await_seq(&source, &StreamSystem::start()), (1..=100).collect::<Vec<_>>());
}

/// `ActorGraphInterpreterSpec.scala:61-106`.
#[test]
fn be_able_to_interpret_a_simple_bidi_stage() {
  let identity = bidi([0, 1]).join(GraphFlow::from_fn(|x| x));
  let source = one_to(10).via(Flow::from_graph(identity));
  assert_eq!(await_seq(&source, &StreamSystem::start()), (1..=10).collect::<Vec<_>>());
}

/// `ActorGraphInterpreterSpec.scala:108-159`.
#[test]
fn be_able_to_interpret_and_reuse_a_simple_bidi_stage() {
  let identity_bidi = bidi([0, 1]);
  let stacked = identity_bidi.clone().atop(identity_bidi.clone()).atop(identity_bidi);
  let source = one_to(10).via(Flow::from_graph(stacked.join(GraphFlow::from_fn(|x| x))));
  assert_eq!(await_seq(&source, &StreamSystem::start()), (1..=10).collect::<Vec<_>>());
}

/// `ActorGraphInterpreterSpec.scala:161-223`: loops the elements of each side back to it.
#[test]
fn be_able_to_interpret_a_rotated_identity_bidi_stage() {
  let system = StreamSystem::start();
  let [take_all1, take_all2] = [(); 2].map(|()| TestSubscriber::<i32>::probe());
  let mut b = GraphDsl::new();
  let (shape, _) = bidi([1, 0]).add_to(&mut b).expect("bidi");
  let (upper, _) = one_to(10).graph().add_to(&mut b).expect("upper source");
  let (lower, _) = one_to(100).graph().add_to(&mut b).expect("lower source");
  let (out1, _) = Sink::from_subscriber(take_all1.clone()).graph().add_to(&mut b).expect("out1");
  let (out2, _) = Sink::from_subscriber(take_all2.clone()).graph().add_to(&mut b).expect("out2");
  b.connect(upper, shape.top().inlet()).expect("source to in1");
  b.connect(shape.bottom().outlet(), out2).expect("out2 to its sink");
  b.connect(lower, shape.bottom().inlet()).expect("source to in2");
  b.connect(shape.top().outlet(), out1).expect("out1 to its sink");
  RunnableGraph::from_graph(b.build_closed().expect("closed graph")).run(&system).expect("the stream runs");

  take_all1.request(200).expect_next_n_elements(1..=100).expect_complete();
  take_all2.request(200).expect_next_n_elements(1..=10).expect_complete();
}

/// `ActorGraphInterpreterSpec.scala:225-247`: the push cannot fail the stage, which is closed, so it is logged.
#[test]
fn be_able_to_properly_report_errors_if_an_error_happens_for_an_already_completed_stage() {
  struct PushAfterCompletion;
  impl OutHandler for PushAfterCompletion {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.complete_stage();
      cx.push(OUT, -1).map_err(StreamError::from_protocol)
    }
  }
  let mut system = StreamSystem::start();
  let (log, errors) = channel();
  let listener = system.actors().function_ref("errors", move |_, message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      log.send(error.message().unwrap_or_default().to_owned()).expect("the test listens");
    }
  });
  system.actors().event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let faily = StageBlueprint::new(
    (0, 1),
    |stage| Outlet::<i32>::new(stage, 0),
    |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_out_handler(0, Box::new(PushAfterCompletion));
      Ok((logic, NotUsed))
    },
  );

  assert_eq!(await_seq(&Source::from_graph(GraphFragment::from_stage(faily)), &system), Vec::<i32>::new());

  let logged = errors.recv_timeout(dilated(WAIT)).expect("an error is logged");
  assert!(logged.starts_with("Error in stage"), "{logged}");
  assert!(errors.recv_timeout(dilated(Duration::from_millis(100))).is_err(), "only one error is logged");
}

/// `ActorGraphInterpreterSpec.scala:249-320`. The interpreter fuzzes only when a seed is set, so there is
/// nothing to turn off.
#[test]
fn be_able_to_properly_handle_case_where_a_stage_fails_before_subscription_happens() {
  /// `passAlong(shape.in, shape.out1)`.
  struct PassAlong;
  impl InHandler for PassAlong {
    fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      let element: i32 = cx.grab(IN)?;
      cx.emit(OutletId::new(1), element).map_err(StreamError::from_protocol)?;
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }
  /// `ignoreTerminateOutput`.
  struct IgnoreTerminateOutput;
  impl OutHandler for IgnoreTerminateOutput {
    fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_downstream_finish(
      &mut self,
      _cx: &mut StageContext<'_>,
      _cause: Option<StreamError>,
    ) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let system = StreamSystem::start();
  let te = StreamError::from_error(Te("Test failure in preStart"));
  let (evil_latch, latched) = channel::<()>();
  let (latched, failure) = (Arc::new(Mutex::new(latched)), te.clone());
  let faily_stage = StageBlueprint::new(
    (1, 2),
    |stage| FanOutShape2::new(Inlet::<i32>::new(stage, 0), Outlet::<i32>::new(stage, 0), Outlet::<i32>::new(stage, 1)),
    move |ins, outs, _| {
      let (latched, failure) = (latched.clone(), failure.clone());
      let mut logic = StageLogic::new(ins, outs);
      logic.set_pre_start(move |cx| {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
        latched.lock().expect("latch").recv_timeout(dilated(WAIT)).map_err(StreamError::from_error)?;
        cx.fail(OUT, failure);
        Ok(())
      });
      logic.set_in_handler(0, Box::new(PassAlong));
      logic.set_out_handler(0, Box::new(IgnoreTerminateOutput));
      logic.set_out_handler(1, Box::new(IgnoreTerminateOutput));
      Ok((logic, NotUsed))
    },
  );
  let [downstream0, downstream1] = [(); 2].map(|()| TestSubscriber::<i32>::probe());
  let upstream = TestPublisher::<i32>::probe();
  let mut b = GraphDsl::new();
  let faily = b.add(faily_stage);
  let (source, _) = Source::from_publisher(upstream.clone()).graph().add_to(&mut b).expect("source");
  let (sink0, _) = Sink::from_subscriber(downstream0.clone()).graph().add_to(&mut b).expect("sink0");
  let (sink1, _) = Sink::from_subscriber(downstream1.clone()).graph().add_to(&mut b).expect("sink1");
  b.connect(source, faily.inlet()).expect("source to in");
  b.connect(faily.out0(), sink0).expect("out0 to its sink");
  b.connect(faily.out1(), sink1).expect("out1 to its sink");
  RunnableGraph::from_graph(b.build_closed().expect("closed graph")).run(&system).expect("the stream runs");

  evil_latch.send(()).expect("the stage waits");
  downstream0.expect_subscription();
  assert!(downstream0.expect_error().same_instance(&te));

  downstream1.request(1);
  upstream.send_next(42);
  downstream1.expect_next(42);
  upstream.send_complete();
  downstream1.expect_complete();
}

/// What a subscription without any effect does, but for a request that is answered with `on_request`.
struct FilthySubscription<F>(F);

impl<F: Fn() -> Result<(), StreamError> + Send + Sync> Subscription for FilthySubscription<F> {
  fn request(&self, _n: i64) -> Result<(), StreamError> {
    (self.0)()
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `upstream.expectCancellation()`, after the subscription and any requests.
fn expect_cancellation<T: Send + 'static>(upstream: &TestPublisher<T>) {
  while !matches!(upstream.expect_event(), PublisherEvent::CancelSubscription) {}
}

/// The error that every other one in the chain of `error` comes from.
fn root_cause(error: &StreamError) -> String {
  let mut cause: &(dyn error::Error + 'static) = error;
  while let Some(source) = cause.source() {
    cause = source;
  }
  cause.to_string()
}

/// The part of `ActorGraphInterpreterSpec.scala:322-349` before the type of the error is looked at: the
/// violation ends the stream on both sides.
#[test]
fn a_publisher_that_violates_the_specification_ends_the_stream_on_both_sides() {
  struct FilthyPublisher;
  impl Publisher<i32> for FilthyPublisher {
    fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
      let violation = || Err(StreamError::from_error(Te("violating your spec")));
      subscriber.on_subscribe(Arc::new(FilthySubscription(violation)))
    }
  }
  let system = StreamSystem::start();
  let (upstream, downstream) = (TestPublisher::<i32>::probe(), TestSubscriber::<i32>::probe());
  let mut b = GraphDsl::new();
  let merge = b.add(Merge::<i32>::new(2, false).expect("two inputs"));
  let (filthy, _) = Source::from_publisher(Arc::new(FilthyPublisher)).graph().add_to(&mut b).expect("filthy");
  let (clean, _) = Source::from_publisher(upstream.clone()).graph().add_to(&mut b).expect("clean");
  let (sink, _) = Sink::from_subscriber(downstream.clone()).graph().add_to(&mut b).expect("sink");
  b.connect(filthy, merge.in_port(0)).expect("filthy to merge");
  b.connect(clean, merge.in_port(1)).expect("clean to merge");
  b.connect(merge.outlet(), sink).expect("merge to sink");
  RunnableGraph::from_graph(b.build_closed().expect("closed graph")).run(&system).expect("the stream runs");

  expect_cancellation(&upstream);
  downstream.expect_subscription();
  assert_eq!(root_cause(&downstream.expect_error()), "violating your spec");
}

/// The part of `ActorGraphInterpreterSpec.scala:351-379` before the type of the error is looked at: the
/// violation ends the other branch and the upstream.
#[test]
fn a_subscriber_that_violates_the_specification_ends_the_other_branch_and_the_upstream() {
  struct FilthySubscriber;
  impl Subscriber<i32> for FilthySubscriber {
    fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
      subscription.request(1)
    }

    fn on_next(&self, _element: i32) -> Result<(), StreamError> {
      Err(StreamError::from_error(Te("violating your spec")))
    }

    fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_complete(&self) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let system = StreamSystem::start();
  let (upstream, downstream) = (TestPublisher::<i32>::probe(), TestSubscriber::<i32>::probe());
  let mut b = GraphDsl::new();
  let also_to = b.add(Broadcast::<i32>::new(2, true).expect("two outputs"));
  let (source, _) = Source::from_publisher(upstream.clone()).graph().add_to(&mut b).expect("source");
  let (side, _) = Sink::from_subscriber(downstream.clone()).graph().add_to(&mut b).expect("side");
  let (filthy, _) = Sink::from_subscriber(Arc::new(FilthySubscriber)).graph().add_to(&mut b).expect("filthy");
  b.connect(source, also_to.inlet()).expect("source to alsoTo");
  b.connect(also_to.out(0), filthy).expect("alsoTo to filthy");
  b.connect(also_to.out(1), side).expect("alsoTo to side");
  RunnableGraph::from_graph(b.build_closed().expect("closed graph")).run(&system).expect("the stream runs");

  upstream.send_next(0);
  downstream.request(1).expect_next(0);
  assert_eq!(root_cause(&downstream.expect_error()), "violating your spec");
  expect_cancellation(&upstream);
}

/// `ActorGraphInterpreterSpec.scala:381-413`.
#[test]
fn trigger_post_stop_in_all_stages_when_abruptly_terminated_and_no_upstream_boundaries() {
  struct Repeat;
  impl OutHandler for Repeat {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.push(OUT, 0).map_err(StreamError::from_protocol)
    }
  }
  let system = StreamSystem::start();
  let (got_stop, stopped) = channel();
  let repeat = StageBlueprint::new(
    (0, 1),
    |stage| Outlet::<i32>::new(stage, 0),
    |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_out_handler(0, Box::new(Repeat));
      Ok((logic, NotUsed))
    },
  );
  let post_stop_snitch_flow = StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::<i32>::new(stage, 0), Outlet::<i32>::new(stage, 0)),
    move |ins, outs, _| {
      let got_stop = got_stop.clone();
      let mut logic = StageLogic::new(ins, outs);
      logic.set_in_handler(0, Box::new(PushTo(OUT, IN)));
      logic.set_out_handler(0, Box::new(PullFrom(IN)));
      logic.set_post_stop(move || got_stop.send(()).expect("the test listens"));
      Ok((logic, NotUsed))
    },
  );
  let downstream = TestSubscriber::<i32>::probe();
  Source::from_graph(GraphFragment::from_stage(repeat))
    .via(Flow::from_graph(GraphFragment::from_stage(post_stop_snitch_flow)))
    .to(Sink::from_subscriber(downstream.clone()))
    .run(&system)
    .expect("the stream runs");
  downstream.request(1).expect_next(0);

  system.shutdown();
  stopped.recv_timeout(dilated(WAIT)).expect("postStop runs");

  let propagated_error = downstream.expect_error();
  assert!(propagated_error.downcast_ref::<AbruptTerminationError>().is_some(), "{propagated_error:?}");
}

/// `ActorGraphInterpreterSpec.scala:416-437`: the second subscription is cancelled and gets no request.
#[test]
fn not_allow_a_second_subscriber() {
  struct SecondSubscription(Sender<&'static str>);
  impl Subscription for SecondSubscription {
    fn request(&self, _n: i64) -> Result<(), StreamError> {
      self.0.send("requested").map_err(StreamError::from_error)
    }

    fn cancel(&self) -> Result<(), StreamError> {
      self.0.send("cancelled").map_err(StreamError::from_error)
    }
  }
  struct SubscribesTwice(Sender<&'static str>);
  impl Publisher<i32> for SubscribesTwice {
    fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
      subscriber.on_subscribe(Arc::new(FilthySubscription(|| Ok(()))))?;
      subscriber.on_subscribe(Arc::new(SecondSubscription(self.0.clone())))
    }
  }
  let system = StreamSystem::start();
  let (signal, signals) = channel();
  let inner = Source::from_publisher(Arc::new(SubscribesTwice(signal)));
  Source::single(())
    .via(flat_map_concat(move |()| inner.clone()))
    .run_with(&Sink::ignore(), &system)
    .expect("the stream runs");
  assert_eq!(signals.recv_timeout(dilated(WAIT)), Ok("cancelled"));
}

/// `ActorGraphInterpreterSpec.scala:439-455`, and then the supervisor lets go of the actor.
#[test]
fn terminate_actor_graph_interpreter_when_initial_shell_completes_without_subfused_interpreters() {
  let mut system = StreamSystem::start();
  let probe = TestProbe::start(&mut system);
  Source::<i32>::from_vec(Vec::new()).to(Sink::ignore()).run(&system).expect("the stream runs");

  if let Some(interpreter) = probe.children_of(&system).first() {
    probe.watch(interpreter);
    probe.expect_terminated(interpreter);
  }
  probe.await_no_children(&system);
}

/// `ActorGraphInterpreterSpec.scala:457-492`.
#[test]
fn continue_working_with_subfused_interpreters_after_initial_shell_reference_is_released() {
  let mut system = StreamSystem::start();
  let probe = TestProbe::start(&mut system);
  let (upstream, downstream) = (TestPublisher::<i32>::probe(), TestSubscriber::<i32>::probe());
  Source::from_publisher(upstream.clone())
    .via(flat_map_concat(|i: i32| Source::single(i * 10)))
    .to(Sink::from_subscriber(downstream.clone()))
    .run(&system)
    .expect("the stream runs");
  let children = probe.children_of(&system);
  let interpreter = children.first().expect("the actor of the stream");
  probe.watch(interpreter);

  downstream.request(3);
  for element in 1..=3 {
    upstream.send_next(element);
    downstream.expect_next(element * 10);
  }
  upstream.send_complete();
  downstream.expect_complete();
  probe.expect_terminated(interpreter);
}

#[test]
fn subfused_shell_keeps_actor_alive_after_initial_shell_completes() {
  let mut actor = ActorGraphInterpreter::new("default", 16, GraphInterpreterShell::new(1, "initial"));
  actor.register_shell(GraphInterpreterShell::new(2, "subfused"));
  assert!(actor.complete_shell(1));
  assert!(!actor.is_stopped(), "actor must stay alive while new_shells is non-empty");
  assert!(actor.finish_shell_registration());
  assert_eq!(actor.active_shell_count(), 1);
  assert!(!actor.is_stopped());
  assert!(actor.complete_shell(2));
  assert!(actor.is_stopped());
}

#[test]
fn abrupt_post_stop_aborts_both_active_and_uninitialized_shells() {
  let mut actor = ActorGraphInterpreter::new("default", 16, GraphInterpreterShell::new(1, "active"));
  actor.register_shell(GraphInterpreterShell::new(2, "uninit"));
  let aborted = actor.post_stop();
  assert!(actor.is_stopped());
  assert!(actor.is_abrupt_stop());
  assert_eq!(aborted.len(), 2);
  for s in &aborted {
    assert!(s.is_completed());
    assert!(s.is_post_stop_invoked());
    assert!(s.aborted_with().unwrap().downcast_ref::<AbruptTerminationError>().is_some());
  }
}

#[test]
fn output_boundary_rejects_second_subscriber() {
  let boundary = ActorOutputBoundary::<i32>::new();
  let sub1 = TestSubscriber::probe();
  let sub2 = TestSubscriber::probe();
  boundary.subscribe(sub1).expect("subscribe");
  boundary.subscribe(sub2.clone()).expect("subscribe");
  assert!(matches!(sub2.expect_event(), SubscriberEvent::OnSubscribe(_)));
  assert!(matches!(sub2.expect_event(), SubscriberEvent::OnError(_)));
}
