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

//! Integration tests for `StreamSupervisor` hierarchy, mailbox registration, context-bound
//! supervision, and shared `FlowNames` sequence numbering (#2787).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dispatch_settings::{DispatchSettings, MailboxKind},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::DEFAULT_DISPATCHER_ID,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  boundary::{ActorOutputBoundary, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamError},
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  stage::StageLogic,
  stage_actor::{StreamSupervisor, StreamSupervisorCommand},
};
use portable_atomic::{AtomicBool, Ordering};

#[test]
fn default_dispatcher_and_stream_mailbox_match_actor_kernel_builtins() {
  assert_eq!(DispatcherAttribute::DEFAULT_DISPATCHER, DEFAULT_DISPATCHER_ID);
  let kind = DispatchSettings::builtin_mailbox_kind(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME)
    .expect("pekko.stream.materializer.mailbox must be registered");
  assert!(matches!(kind, MailboxKind::SingleConsumerOnlyUnboundedMailbox));
}

#[test]
fn interpreter_actor_is_parented_under_stream_supervisor_with_flow_name_prefix() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new("StreamDispatcherHierarchySpec", boundary);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor).with_name_prefix("customFlow");
  let interpreter = GraphInterpreter::new(vec![StageLogic::new(Vec::new(), Vec::new())], Vec::new());

  let actor_ref = materializer.materialize_interpreter(interpreter, None).expect("spawn interpreter");
  system.run_until_idle();

  let expected_prefix = format!("{}/customFlow-0-0-", supervisor.actor_ref().path());
  assert!(
    actor_ref.path().to_string().starts_with(&expected_prefix),
    "expected interpreter path to start with {expected_prefix}, got {}",
    actor_ref.path()
  );

  materializer.shutdown();
  system.run_until_idle();
  assert!(materializer.is_shutdown());
  assert!(supervisor.actor_ref().is_terminated());
  assert!(actor_ref.is_terminated());
}

struct ParentActor {
  supervisor_slot: Arc<Mutex<Option<StreamSupervisor>>>,
  have_shut_down: Arc<AtomicBool>,
}

impl Actor for ParentActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let supervisor = StreamSupervisor::start_in_context(context, &Attributes::defaults(), self.have_shut_down.clone())
      .map_err(ActorError::custom)?;
    *self.supervisor_slot.lock().expect("slot") = Some(supervisor);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn start_in_context_parents_stream_supervisor_under_actor_and_stops_on_parent_stop() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new("StreamSupervisorInContextSpec", boundary);
  let supervisor_slot: Arc<Mutex<Option<StreamSupervisor>>> = Arc::new(Mutex::new(None));
  let have_shut_down = Arc::new(AtomicBool::new(false));
  let slot_clone = supervisor_slot.clone();
  let flag_clone = have_shut_down.clone();
  let parent: ActorRef = system.actor_of(Props::new(move || ParentActor {
    supervisor_slot: slot_clone.clone(),
    have_shut_down: flag_clone.clone(),
  }));
  system.run_until_idle();

  let supervisor = supervisor_slot.lock().expect("slot").clone().expect("context supervisor");
  assert!(
    supervisor.actor_ref().path().to_string().starts_with(&format!("{}/StreamSupervisor-", parent.path())),
    "expected supervisor under parent {}, got {}",
    parent.path(),
    supervisor.actor_ref().path()
  );

  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let interpreter = GraphInterpreter::new(vec![StageLogic::new(Vec::new(), Vec::new())], Vec::new());
  let child = materializer.materialize_interpreter(interpreter, None).expect("spawn child");
  system.run_until_idle();

  system.stop(&parent);
  system.run_until_idle();

  assert!(parent.is_terminated());
  assert!(supervisor.actor_ref().is_terminated());
  assert!(child.is_terminated());
  assert!(have_shut_down.load(Ordering::Acquire));
  assert!(materializer.is_shutdown());
}

#[test]
fn multiple_materializers_sharing_one_supervisor_generate_unique_flow_names() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new("SharedFlowNamesSpec", boundary);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");

  let mat1 = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let mat2 = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let mat3 = mat2.with_name_prefix("alt");

  let g1 = GraphInterpreter::new(vec![StageLogic::new(Vec::new(), Vec::new())], Vec::new());
  let g2 = GraphInterpreter::new(vec![StageLogic::new(Vec::new(), Vec::new())], Vec::new());
  let g3 = GraphInterpreter::new(vec![StageLogic::new(Vec::new(), Vec::new())], Vec::new());

  let c1 = mat1.materialize_interpreter(g1, None).expect("first materializer spawn");
  let c2 = mat2.materialize_interpreter(g2, None).expect("second materializer spawn must not collide");
  let c3 = mat3.materialize_interpreter(g3, None).expect("prefixed materializer spawn must share sequence");
  system.run_until_idle();

  let base = supervisor.actor_ref().path().to_string();
  assert!(c1.path().to_string().starts_with(&format!("{base}/flow-0-0-")), "got {}", c1.path());
  assert!(c2.path().to_string().starts_with(&format!("{base}/flow-1-0-")), "got {}", c2.path());
  assert!(c3.path().to_string().starts_with(&format!("{base}/alt-2-0-")), "got {}", c3.path());

  mat1.shutdown();
  system.run_until_idle();
}

#[test]
fn shared_supervisor_shutdown_aborts_retained_boundaries_across_materializers() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = ActorSystem::new("SharedRetentionShutdownSpec", boundary);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  system.run_until_idle();

  let mat1 = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let mat2 = StreamMaterializer::defaults().with_supervisor(&supervisor);

  let upstream = ActorOutputBoundary::<i32>::new();
  let publisher =
    Source::from_publisher(upstream.clone()).run_with(&Sink::as_publisher(true), &mat2).expect("the stream runs");
  let failures = Arc::new(Failures::default());
  publisher.subscribe(failures.clone()).expect("subscribe");
  system.run_until_idle();
  assert!(mat2.retained_count() > 0);
  assert!(failures.0.lock().expect("failures").is_empty());

  // Shutting down `mat1` must propagate through the shared retention registry to `mat2`.
  mat1.shutdown();
  system.run_until_idle();

  assert!(mat2.is_shutdown());
  assert_eq!(mat2.retained_count(), 0);
  let seen = failures.0.lock().expect("failures");
  assert_eq!(seen.len(), 1, "the publisher of mat2 must be aborted on mat1.shutdown()");
  assert!(seen[0].downcast_ref::<AbruptTerminationError>().is_some(), "{:?}", seen[0]);
  assert!(upstream.is_downstream_cancelled(), "the upstream of the stream on mat2 must be cancelled");
  let refused = Source::<i32, _>::never().run_with(&Sink::as_publisher(true), &mat2);
  assert!(refused.is_err(), "mat2 must reject new streams after shared supervisor shutdown");
}

/// A subscriber that keeps its failures.
#[derive(Default)]
struct Failures(Mutex<Vec<StreamError>>);

impl Subscriber<i32> for Failures {
  fn on_subscribe(&self, _subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("failures").push(error);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Keeps the actor references it receives.
struct RefProbe {
  received: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for RefProbe {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let child = message.downcast_ref::<ActorRef>().ok_or_else(|| ActorError::message("expected an ActorRef"))?;
    self.received.lock().expect("received").push(child.clone());
    Ok(())
  }
}

fn materialize_idle(name: &str) -> StreamSupervisorCommand {
  StreamSupervisorCommand::Materialize { props: Box::new(Props::new(|| Idle)), name: name.to_string() }
}

#[test]
fn materialize_command_replies_with_the_started_child() {
  let mut system = ActorSystem::new("MaterializeCommandSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let received = Arc::new(Mutex::new(Vec::new()));
  let probe_received = received.clone();
  let probe = system.actor_of(Props::new(move || RefProbe { received: probe_received.clone() }));

  supervisor.actor_ref().tell(materialize_idle("island"), probe);
  system.run_until_idle();

  let children = received.lock().expect("received").clone();
  assert_eq!(children.len(), 1, "Materialize answers once");
  assert_eq!(children[0].path().to_string(), format!("{}/island", supervisor.actor_ref().path()));
  assert!(!children[0].is_terminated());

  system.stop(supervisor.actor_ref());
  system.run_until_idle();
  assert!(children[0].is_terminated(), "the child belongs to the supervisor");
}

/// Pekko's default `preRestart` runs `postStop` (`Actor.scala:627-633`), which sets `haveShutDown`
/// (`ActorMaterializerImpl.scala:259`), and nothing clears it again.
#[test]
fn a_restarted_supervisor_leaves_its_materializer_shut_down() {
  let mut system = ActorSystem::new("SupervisorRestartSpec", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let received = Arc::new(Mutex::new(Vec::new()));
  let probe_received = received.clone();
  let probe = system.actor_of(Props::new(move || RefProbe { received: probe_received.clone() }));

  supervisor.actor_ref().tell(materialize_idle("island"), probe.clone());
  system.run_until_idle();
  let first = received.lock().expect("received")[0].clone();
  assert!(!materializer.is_shutdown());

  supervisor.actor_ref().tell(materialize_idle("island"), probe.clone());
  system.run_until_idle();
  assert!(first.is_terminated(), "the restart stops the children");
  assert!(!supervisor.actor_ref().is_terminated(), "a name that is taken restarts the supervisor");

  supervisor.actor_ref().tell(materialize_idle("island"), probe);
  system.run_until_idle();
  assert_eq!(received.lock().expect("received").len(), 2, "the restarted supervisor runs");

  assert!(materializer.is_shutdown());
  let interpreter = GraphInterpreter::new(vec![StageLogic::new(Vec::new(), Vec::new())], Vec::new());
  assert!(materializer.materialize_interpreter(interpreter, None).is_err());
}

#[test]
fn attaching_another_supervisor_keeps_an_attached_materializer_shut_down() {
  let mut system = ActorSystem::new("ReattachAfterShutdownSpec", Arc::new(ChannelBoundary::new()));
  let first = StreamSupervisor::start(&system).expect("first supervisor");
  let second = StreamSupervisor::start(&system).expect("second supervisor");
  let closed = StreamMaterializer::defaults().with_supervisor(&first);
  closed.shutdown();

  let reattached = closed.with_supervisor(&second);
  system.run_until_idle();

  assert!(reattached.is_shutdown());
  assert!(!second.actor_ref().is_terminated(), "the closed materializer does not stop the live supervisor");
  let interpreter = GraphInterpreter::new(vec![StageLogic::new(Vec::new(), Vec::new())], Vec::new());
  assert!(reattached.materialize_interpreter(interpreter, None).is_err());
}
