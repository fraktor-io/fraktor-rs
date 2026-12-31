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

//! Port of `stream-tests/.../ActorMaterializerSpec.scala` (#1888).

use std::{
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    extension::{Extension, ExtensionError, ExtensionId},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes, SubscriptionTimeoutMode},
  boundary::ActorOutputBoundary,
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, AbruptTerminationError, MaterializerError, StreamError},
  graph_ops::{junction::Concat, GraphFragment},
  materializer::{StreamMaterializer, SystemMaterializerId},
  operators::{basic_sources_sinks::MaybeSource, sink::OnCompleteSink, MapStage},
  stage::StageLogic,
  stage_actor::{StreamSupervisor, StreamSupervisorCommand, StreamSupervisorReply},
  traversal::{MatValue, Traversal, TraversalBuilder},
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSink};

use crate::support::{started_system, started_system_with_dispatchers, SinkOf, SourceOf, TestTime};

const STREAM_DISPATCHER: &str = "pekko.test.stream-dispatcher";

/// The extension whose creation blocks on a new materializer
/// (`IndirectMaterializerCreation`, `ActorMaterializerSpec.scala:38-54`).
struct IndirectMaterializerCreation {
  mat: StreamMaterializer,
}

impl Extension for IndirectMaterializerCreation {}

struct IndirectMaterializerCreationId;

impl IndirectMaterializerCreationId {
  fn create(system: &WeakActorSystem) -> Result<IndirectMaterializerCreation, ExtensionError> {
    let mat = system
      .extension(&SystemMaterializerId)?
      .create_additional_system_materializer()
      .map_err(|error| ExtensionError::new("SystemMaterializerError", error.to_string()))?;
    Ok(IndirectMaterializerCreation { mat })
  }
}

impl ExtensionId for IndirectMaterializerCreationId {
  type Ext = IndirectMaterializerCreation;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    Self::create(&system.downgrade())
  }
}

/// `ActorMaterializerSpec.scala:61-94`: one more lookup than the default dispatcher has threads, so
/// that every thread of it waits for the extension.
#[test]
fn not_suffer_from_deadlock() {
  const THREADS: usize = 4;
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().expect("default executor");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
  let four_threads = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ForkJoin)
    .with_parallelism_min(THREADS)
    .with_parallelism_factor(0.5)
    .with_parallelism_max(THREADS);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
    .with_executor_settings(DEFAULT_DISPATCHER_ID, four_threads)
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup("ActorMaterializerSpec-deadlock", boundary, setup);

  let (created, results) = channel();
  let dispatcher = system.execution_context();
  for _ in 0..=THREADS {
    let (system, created) = (system.downgrade(), created.clone());
    dispatcher
      .execute(Box::new(move || {
        let id = IndirectMaterializerCreationId;
        let extension = system.register_extension_with(&id, IndirectMaterializerCreationId::create);
        created.send(extension.map(|extension| extension.mat.is_shutdown())).expect("the test listens");
      }))
      .expect("dispatcher accepts task");
  }
  for _ in 0..=THREADS {
    let shut_down = results.recv_timeout(TestTime::dilated(Duration::from_secs(10))).expect("no thread starves");
    assert_eq!(shut_down, Ok(false));
  }
  drop(system.terminate());
}

#[test]
fn report_shutdown_status_properly() {
  let (_system, mat) = started_system("ActorMaterializerSpec");
  assert!(!mat.is_shutdown());
  mat.shutdown();
  assert!(mat.is_shutdown());
}

#[test]
fn reject_materialization_after_shutdown() {
  let (_system, mat) = started_system("ActorMaterializerSpec");
  mat.shutdown();
  let err = mat.materialize_traversal(&Traversal::empty()).unwrap_err();
  assert_eq!(err.downcast_ref(), Some(&MaterializerError::ShutDown));
}

#[test]
fn reject_materialization_when_shut_down_during_materialization() {
  let (_system, mat) = started_system("ActorMaterializerSpec");
  let mat = Arc::new(mat);
  let mat_clone = mat.clone();
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, move |ins, outs, _| {
    mat_clone.shutdown();
    Ok((StageLogic::new(ins, outs), MatValue::not_used()))
  });
  b.complete().unwrap();
  let err = mat.materialize_traversal(&b.build_traversal().unwrap()).unwrap_err();
  assert_eq!(err.downcast_ref(), Some(&MaterializerError::ShutDownDuringMaterialization));
}

#[test]
fn shutdown_aborts_active_stream_boundary_and_rejects_new_sources() {
  let custom = StreamAttributes::defaults()
    .with_subscription_timeout_mode(SubscriptionTimeoutMode::Warn)
    .with_subscription_timeout_millis(123);
  let mut system = ActorSystem::new("ActorMaterializerSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let mat = StreamMaterializer::new(custom).with_supervisor(&supervisor);
  let derived = mat.with_attributes(Attributes::name("named"));
  assert_eq!(derived.attributes().subscription_timeout_mode(), SubscriptionTimeoutMode::Warn);
  assert_eq!(derived.attributes().subscription_timeout_millis(), 123);

  let probe = Source::single(42).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  system.run_until_idle();
  probe.expect_subscription();
  let ext_boundary = ActorOutputBoundary::new();
  ext_boundary.offer_upstream(77);
  let ext_probe = Source::from_publisher(ext_boundary).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  ext_probe.expect_subscription();
  assert_eq!(mat.retained_count(), 2);

  mat.shutdown();
  system.run_until_idle();
  assert!(mat.is_shutdown());
  assert_eq!(mat.retained_count(), 0);
  match probe.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<AbruptTerminationError>().is_some()),
    | _ => panic!("expected AbruptTerminationError"),
  }
  match ext_probe.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<AbruptTerminationError>().is_some()),
    | _ => panic!("expected AbruptTerminationError for from_publisher"),
  }

  let late = Source::single(99).run_with(&TestSink::probe(), &mat);
  let late = late.err().expect("a shut down materializer runs nothing");
  assert_eq!(late.downcast_ref(), Some(&MaterializerError::ShutDown));
  assert_eq!(mat.retained_count(), 0);
}

/// Hands the replies of a [`StreamSupervisor`] to the test (`testActor`).
struct Replies(Sender<StreamSupervisorReply>);

impl Actor for Replies {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let reply = message.downcast_ref::<StreamSupervisorReply>().expect("only the supervisor answers").clone();
    self.0.send(reply).map_err(ActorError::custom)
  }
}

/// `ActorMaterializerSpec.scala:136-146`.
#[test]
fn shut_down_the_supervisor_actor_it_encapsulates() {
  let (mut system, mat) = started_system_with_dispatchers("ActorMaterializerSpec", &[]);
  let (sender, replies) = channel();
  let test_actor = system.actor_of(Props::new(move || Replies(sender.clone())));
  let supervisor = mat.supervisor().expect("a materializer with a supervisor").actor_ref().clone();

  let maybe = Source::from_graph(GraphFragment::from_stage(SourceOf::<_, i32>::new(MaybeSource::<i32>::new())));
  let _promise = maybe.to(Sink::ignore()).run(&mat).expect("the stream runs");
  supervisor.tell(StreamSupervisorCommand::GetChildren, test_actor.clone());
  match replies.recv_timeout(TestTime::dilated(Duration::from_secs(3))) {
    | Ok(StreamSupervisorReply::Children(children)) => assert_eq!(children.len(), 1),
    | other => panic!("expected Children, got {other:?}"),
  }
  mat.shutdown();

  supervisor.tell(StreamSupervisorCommand::GetChildren, test_actor);
  let late = replies.recv_timeout(TestTime::dilated(Duration::from_secs(1)));
  assert_eq!(late, Err(RecvTimeoutError::Timeout));
}

/// What the stream of [`ActorWithMaterializer`] tells the probe.
#[derive(Debug)]
enum Signal {
  Element(&'static str),
  Done(Result<(), StreamError>),
}

/// Runs a stream that never ends by itself on a materializer of its own context
/// (`ActorMaterializerSpec.scala:168-187`).
struct ActorWithMaterializer(Sender<Signal>);

impl ActorWithMaterializer {
  /// `Source.repeat("hello").take(1).concat(Source.maybe)`.
  fn hello_then_nothing() -> Source<&'static str> {
    Source::from_graph(GraphFragment::new(|builder| {
      let concat = builder.add_with_detached_inputs(Concat::new(2).expect("two inputs"))?;
      let (hello, mat) = Source::single("hello").graph().add_to(builder)?;
      let maybe = builder.add(SourceOf::<_, &'static str>::new(MaybeSource::<&'static str>::new()));
      builder.connect(hello, concat.in_port(0))?;
      builder.connect(maybe, concat.in_port(1))?;
      Ok((concat.outlet(), mat))
    }))
  }
}

impl Actor for ActorWithMaterializer {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mat = StreamMaterializer::from_context_with_attributes(context, Attributes::dispatcher(STREAM_DISPATCHER))
      .map_err(ActorError::custom)?;
    let (elements, done) = (self.0.clone(), self.0.clone());
    let tell = MapStage::new(move |element| elements.send(Signal::Element(element)).expect("the test listens"));
    let on_complete = OnCompleteSink::<()>::new(move |signal| {
      done.send(Signal::Done(signal)).expect("the test listens");
    });
    let sink = Sink::from_graph(GraphFragment::from_stage(SinkOf::<_, ()>::new(on_complete)));
    Self::hello_then_nothing().via_stage(tell).run_with(&sink, &mat).map(drop).map_err(ActorError::custom)
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// `ActorMaterializerSpec.scala:148-156`.
#[test]
fn terminate_if_actor_context_it_was_created_from_terminates() {
  let (mut system, _mat) = started_system_with_dispatchers("ActorMaterializerSpec", &[STREAM_DISPATCHER]);
  let (sender, probe): (_, Receiver<Signal>) = channel();
  let props = Props::new(move || ActorWithMaterializer(sender.clone())).with_dispatcher(STREAM_DISPATCHER);
  let actor = system.actor_of(props);

  let within = TestTime::dilated(Duration::from_secs(3));
  let first = probe.recv_timeout(within);
  assert!(matches!(first, Ok(Signal::Element("hello"))), "{first:?}");
  actor.tell(PoisonPill, actor.no_sender());
  match probe.recv_timeout(within) {
    | Ok(Signal::Done(Err(error))) => {
      assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error:?}");
    },
    | other => panic!("expected a failure, got {other:?}"),
  }
}

/// `ActorMaterializerSpec.scala:158-163`.
#[test]
fn report_correctly_if_it_has_been_shut_down_from_the_side() {
  let (mut system, mat) = started_system("ActorMaterializerSpec");
  assert!(!mat.is_shutdown());
  drop(system.terminate_and_run());
  assert!(mat.is_shutdown());
}

/// `Materializer.matFromSystem` and an explicit materializer both have a supervisor
/// (`PhasedFusingActorMaterializer.scala:112-135`): without one, no actor can run the stages.
#[test]
fn reject_materialization_without_a_stream_supervisor() {
  let mat = StreamMaterializer::defaults();
  let graph = Source::single(42).to(TestSink::probe());
  for result in [graph.run(&mat).err(), Source::single(42).run_with(&TestSink::probe(), &mat).err()] {
    let error = result.expect("no actor can run the stages");
    assert_eq!(error.downcast_ref(), Some(&MaterializerError::NoSupervisor));
  }
}
