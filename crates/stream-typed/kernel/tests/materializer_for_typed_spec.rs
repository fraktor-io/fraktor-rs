// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala` (4 cases, #257).

extern crate fraktor_actor;

use std::{
  convert::Infallible,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamError},
  graph_ops::{GraphDsl, GraphStage},
  materializer::{StreamMaterializer, SystemMaterializer, SystemMaterializerError},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::TestSink;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run_single_head(value: &'static str, mat: &StreamMaterializer) -> String {
  let probe = Source::single(value.to_owned()).run_with(&TestSink::probe(), mat).expect("the stream runs");
  let system = mat.supervisor().expect("stream supervisor").system();
  system.run_until_idle();
  probe.request(1);
  system.run_until_idle();
  let item = probe.expect_next_n(1).into_iter().next().expect("single element");
  probe.expect_complete();
  item
}

/// `Sink.head` whose element goes to an actor, since the actor that runs the stream must not wait for it.
struct HeadTo(ActorRef<String>);

impl Subscriber<String> for HeadTo {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(1)
  }

  fn on_next(&self, element: String) -> Result<(), StreamError> {
    self.0.tell(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.0.tell(error.to_string());
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

type ErrorHook = Arc<dyn Fn(&StreamError) + Send + Sync>;

struct IgnoringSubscriber {
  on_error_tx: Mutex<Option<mpsc::Sender<StreamError>>>,
  error_count: Arc<AtomicUsize>,
  on_error_hook: Option<ErrorHook>,
}

impl IgnoringSubscriber {
  fn new(
    on_error_tx: mpsc::Sender<StreamError>,
    error_count: Arc<AtomicUsize>,
    on_error_hook: Option<ErrorHook>,
  ) -> Arc<Self> {
    Arc::new(Self { on_error_tx: Mutex::new(Some(on_error_tx)), error_count, on_error_hook })
  }
}

impl Subscriber<String> for IgnoringSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(1)
  }

  fn on_next(&self, _element: String) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.error_count.fetch_add(1, Ordering::AcqRel);
    if let Some(hook) = self.on_error_hook.as_ref() {
      hook(&error);
    }
    if let Some(tx) = self.on_error_tx.lock().expect("on_error_tx lock").take() {
      let _sent = tx.send(error);
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

// MaterializerForTypedSpec.scala:36-39 — "use system materializer by default"
#[test]
fn use_system_materializer_by_default() {
  let mut kit = ActorTestKit::new("MaterializerForTypedSpecDefault");
  let sys_mat_first = SystemMaterializer::get(kit.system());
  let sys_mat_second = SystemMaterializer::get(kit.system());
  assert!(Arc::ptr_eq(&sys_mat_first, &sys_mat_second));
  assert!(!sys_mat_first.materializer().is_shutdown());

  let result = run_single_head("hello", sys_mat_first.materializer());
  assert_eq!(result, "hello");
  kit.shutdown_test_kit();
}

// MaterializerForTypedSpec.scala:41-45 — "allow for custom instances for special cases"
#[test]
fn allow_for_custom_instances_for_special_cases() {
  let mut kit = ActorTestKit::new("MaterializerForTypedSpecCustom");
  let default_mat = SystemMaterializer::get(kit.system());
  let custom_mat = TypedMaterializer::from_system_with_attributes(kit.system(), Attributes::name("custom"))
    .expect("custom system materializer");

  let result = run_single_head("hello", custom_mat.stream_materializer());
  assert_eq!(result, "hello");
  assert_eq!(custom_mat.stream_materializer().default_attributes().name_lifted().as_deref(), Some("custom"));

  custom_mat.shutdown();
  assert!(custom_mat.is_shutdown());
  assert!(!default_mat.materializer().is_shutdown());
  kit.shutdown_test_kit();
}

// MaterializerForTypedSpec.scala:47-61 — "allow for actor context bound instances"
#[test]
fn allow_for_actor_context_bound_instances() {
  let mut kit = ActorTestKit::new("MaterializerForTypedSpecActorBound");
  let probe = kit.create_test_probe::<String>();
  let reply_ref = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let materializer_for_actor = TypedMaterializer::from_context(context).expect("context-bound materializer");
    let reply = reply_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      if msg == "run" {
        let head = Sink::from_subscriber(Arc::new(HeadTo(reply.clone())));
        let source = Source::single("hello".to_owned());
        source.run_with(&head, materializer_for_actor.stream_materializer()).expect("the stream runs");
      }
      Behaviors::same()
    })
  }));

  actor.tell("run".to_owned());
  let received = probe.expect_message_within(Duration::from_secs(3), "hello".to_owned());
  assert_eq!(received, "hello");
  kit.shutdown_test_kit();
}

// MaterializerForTypedSpec.scala:63-78 — "should kill streams with bound actor context"
#[test]
fn should_kill_streams_with_bound_actor_context() {
  let mut kit = ActorTestKit::new("MaterializerForTypedSpecKillStreams");
  let ready_probe = kit.create_test_probe::<()>();
  let ready_ref = ready_probe.actor_ref().clone();
  let err_probe = kit.create_test_probe::<bool>();
  let err_ref = err_probe.actor_ref().clone();
  let bound_mat_slot: Arc<Mutex<Option<TypedMaterializer>>> = Arc::new(Mutex::new(None));
  let bound_mat_store = bound_mat_slot.clone();
  let error_count = Arc::new(AtomicUsize::new(0));
  let error_count_cb = error_count.clone();

  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let mat = TypedMaterializer::from_context(context).expect("context-bound materializer");
    *bound_mat_store.lock().expect("bound_mat_store lock") = Some(mat.clone());
    let boundary = ActorOutputBoundary::<String>::new();
    let mat_for_reentry = mat.clone();
    let notify_err = err_ref.clone();
    let hook: ErrorHook = Arc::new(move |err| {
      mat_for_reentry.shutdown();
      notify_err.tell(err.downcast_ref::<AbruptTerminationError>().is_some());
    });
    let (err_tx, _err_rx) = mpsc::channel::<StreamError>();
    let subscriber = IgnoringSubscriber::new(err_tx, error_count_cb.clone(), Some(hook));
    Source::from_publisher(boundary)
      .run_with(&Sink::from_subscriber(subscriber), mat.stream_materializer())
      .expect("materialized");
    ready_ref.tell(());

    Behaviors::receive_message(|_msg: String| Behaviors::stopped())
  }));

  ready_probe.expect_message_within(Duration::from_secs(3), ());
  let bound_mat = bound_mat_slot.lock().expect("bound_mat_slot lock").clone().expect("bound materializer");
  assert_eq!(bound_mat.retained_count(), 1);

  actor.tell("kill".to_owned());
  err_probe.expect_message_within(Duration::from_secs(3), true);
  assert!(bound_mat.is_shutdown());
  assert_eq!(bound_mat.retained_count(), 0);
  // Idempotent / re-entrant shutdown must never double-fail active streams.
  bound_mat.shutdown();
  assert_eq!(error_count.load(Ordering::Acquire), 1);
  kit.shutdown_test_kit();
}

// Regression for #310: `shutdown` stops the lifecycle child, as `PhasedFusingActorMaterializer.shutdown`
// sends `PoisonPill` to its supervisor, while the owning actor keeps running.
#[test]
fn shutdown_stops_lifecycle_child_while_owning_actor_stays_alive() {
  let mut kit = ActorTestKit::new("MaterializerForTypedSpecShutdownStopsChild");
  let child_probe = kit.create_test_probe::<ActorRef<Infallible>>();
  let child_ref = child_probe.actor_ref().clone();
  let echo_probe = kit.create_test_probe::<String>();
  let echo_ref = echo_probe.actor_ref().clone();
  let mat_slot: Arc<Mutex<Option<TypedMaterializer>>> = Arc::new(Mutex::new(None));
  let mat_store = mat_slot.clone();

  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let mat = TypedMaterializer::from_context(context).expect("context-bound materializer");
    *mat_store.lock().expect("mat_store lock") = Some(mat);
    let mut children = context.children();
    assert_eq!(children.len(), 1, "the lifecycle actor is the only child");
    child_ref.tell(children.remove(0));
    let echo = echo_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      echo.tell(msg);
      Behaviors::same()
    })
  }));

  let lifecycle_child = child_probe.receive_message_within(Duration::from_secs(3));
  let mat = mat_slot.lock().expect("mat_slot lock").clone().expect("bound materializer");
  mat.shutdown();
  assert!(mat.is_shutdown());
  child_probe.expect_terminated_within(&lifecycle_child, Duration::from_secs(3));

  actor.tell("still alive".to_owned());
  echo_probe.expect_message_within(Duration::from_secs(3), "still alive".to_owned());
  kit.shutdown_test_kit();
}

// Regression for #310: a system that has terminated refuses a materializer with an error, as Pekko
// creates no children in a terminated actor (`actor/dungeon/Children.scala:313-314`).
#[test]
fn from_system_after_termination_returns_error() {
  let mut kit = ActorTestKit::new("MaterializerForTypedSpecAfterTermination");
  kit.shutdown_test_kit();

  let error = TypedMaterializer::from_system(kit.system()).err().expect("lookup after termination fails");
  assert!(
    matches!(error, SystemMaterializerError::Supervisor(ActorCreationError::Spawn(_))),
    "unexpected error: {error:?}"
  );
  let error = TypedMaterializer::from_system_with_attributes(kit.system(), Attributes::name("late"))
    .err()
    .expect("lookup after termination fails");
  assert!(
    matches!(error, SystemMaterializerError::Supervisor(ActorCreationError::Spawn(_))),
    "unexpected error: {error:?}"
  );
}

struct GraphProbeStage {
  started: ActorRef<()>,
  stopped: ActorRef<()>,
}

impl GraphStage for GraphProbeStage {
  type Shape = ();
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, _stage: usize) -> Self::Shape {}

  fn create_logic_and_materialized_value(
    &self,
    _ins: Vec<usize>,
    _outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), Vec::new());
    let started = self.started.clone();
    let stopped = self.stopped.clone();
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      started.tell(());
      Ok(())
    });
    logic.set_post_stop(move || {
      stopped.tell(());
    });
    Ok((logic, NotUsed))
  }
}

#[test]
fn typed_materializer_supports_closed_graph_out_of_the_box() {
  let mut kit = ActorTestKit::new("MaterializerForTypedSpecClosedGraph");
  let started_probe = kit.create_test_probe::<()>();
  let stopped_probe = kit.create_test_probe::<()>();
  let started_ref = started_probe.actor_ref().clone();
  let stopped_ref = stopped_probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let mat = TypedMaterializer::from_context(context).expect("context-bound materializer");
    let mut dsl = GraphDsl::new();
    dsl.add(GraphProbeStage { started: started_ref.clone(), stopped: stopped_ref.clone() });
    let closed = dsl.build_closed().expect("closed graph");
    mat.stream_materializer().materialize_graph(&closed).expect("materialize_graph works out of the box");
    Behaviors::receive_message(|_msg: String| Behaviors::stopped())
  }));

  started_probe.expect_message_within(Duration::from_secs(3), ());
  actor.tell("stop".to_owned());
  stopped_probe.expect_message_within(Duration::from_secs(3), ());
  kit.shutdown_test_kit();
}
