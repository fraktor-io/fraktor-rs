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
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  stage::StageLogic,
  stage_actor::StreamSupervisor,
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

  let mat1 = StreamMaterializer::defaults().with_supervisor(&supervisor);
  let mat2 = StreamMaterializer::defaults().with_supervisor(&supervisor);

  let fanout = mat2.create_fanout_publisher::<i32>(&Attributes::defaults()).expect("fanout boundary");
  let upstream_cancelled = Arc::new(AtomicBool::new(false));
  let cancel_flag = upstream_cancelled.clone();
  fanout.set_upstream_cancel_hook(move || {
    cancel_flag.store(true, Ordering::Release);
  });
  assert_eq!(mat2.retained_count(), 1);
  assert!(!fanout.is_stage_failed());

  // Shutting down `mat1` must propagate through the shared retention registry to `mat2`.
  mat1.shutdown();
  system.run_until_idle();

  assert!(mat2.is_shutdown());
  assert_eq!(mat2.retained_count(), 0);
  assert!(fanout.is_stage_failed(), "fanout boundary owned by mat2 must be aborted on mat1.shutdown()");
  assert!(upstream_cancelled.load(Ordering::Acquire), "upstream cancel hook on mat2 boundary must fire");
  assert!(
    mat2.create_fanout_publisher::<i32>(&Attributes::defaults()).is_err(),
    "mat2 must reject new boundary registrations after shared supervisor shutdown"
  );
}
