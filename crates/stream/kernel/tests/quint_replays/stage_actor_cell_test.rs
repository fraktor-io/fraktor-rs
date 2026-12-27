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

//! A stage that owns a function reference waits until its supervisor has a cell
//! (`GraphStage.scala:315-336`, `ActorRefSource.scala:69-90`, #2773).

use std::{
  sync::Arc,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef, actor_system::ActorSystem, extension::ExtensionCreationTimeout,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::{MaterializerError, StreamError},
  operators::OverflowStrategy,
  stage::StageLogic,
  stage_actor::{StageActorError, StreamSupervisor},
};

use crate::gated_executor::GatedExecutor;
use crate::system_materializer_guardian_mbt_test::{dilated, wait_until};
use crate::system_materializer_start_test::returns_only_after_the_guardian_ran;

/// Makes the stage of an actor source, which registers its reference at once.
fn source_stage(supervisor: &StreamSupervisor) -> Result<(StageLogic, ActorRef), StreamError> {
  ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 2, OverflowStrategy::Fail)
    .try_create_logic(0, &Attributes::defaults(), supervisor)
}

// GraphStage.scala:319-326
#[test]
fn a_stage_waits_for_the_cell_of_its_supervisor() {
  let internal = GatedExecutor::new();
  let system = internal.start_system("StageWaitsForTheCell");
  let (system, path, stage) = returns_only_after_the_guardian_ran(&internal, move || {
    // `/system` runs on the internal dispatcher, and it has not handled the `Supervise` yet.
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let stage = source_stage(&supervisor);
    (system, supervisor.actor_ref().path(), stage)
  });

  let (_logic, reference) = stage.expect("the supervisor has its cell now");
  assert_eq!(reference.path().parent(), path, "the reference is below the supervisor");
  assert_eq!(system.resolve_actor_ref(&reference.path()), reference);
}

/// The creation timeout of the systems whose supervisor never starts.
const SHORT_LIMIT: Duration = Duration::from_millis(50);

fn start_system(name: &str, internal: &GatedExecutor, limit: Duration) -> ActorSystem {
  let setup = internal.setup().with_setup(ExtensionCreationTimeout::new(limit));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn assert_gives_up_at_the_limit(supervisor: &StreamSupervisor, limit: Duration) {
  let begun = Instant::now();
  let refused = source_stage(supervisor).err().expect("the supervisor has no cell");
  assert_eq!(refused.downcast_ref(), Some(&StageActorError::SupervisorTimedOut(limit)));
  assert!(begun.elapsed() >= limit, "the stage gave up after {:?}, before the limit", begun.elapsed());
}

// GraphStage.scala:322-324
#[test]
fn a_stage_waits_no_longer_than_the_creation_timeout_of_the_system() {
  let internal = GatedExecutor::new();
  let limit = dilated(SHORT_LIMIT);
  let mut system = start_system("StageGivesUp", &internal, limit);
  internal.hold();
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");

  assert_gives_up_at_the_limit(&supervisor, limit);
  internal.release();

  drop(system.terminate_and_run());
}

// GraphStage.scala:322-324, RepointableActorRef.scala:259-281: the question stays in the `UnstartedCell`.
#[test]
fn a_stage_waits_for_the_creation_timeout_when_the_parent_has_ended_on_its_thread() {
  let internal = GatedExecutor::new();
  let limit = dilated(SHORT_LIMIT);
  let mut system = start_system("StageOfAnEndedParent", &internal, limit);
  internal.hold();
  // `/system` has its stop ahead of the `Supervise` for the supervisor.
  let any_child = StreamSupervisor::start(&system).expect("a first child").actor_ref().path();
  system.stop(&system.resolve_actor_ref(&any_child.parent()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  internal.release();
  wait_until(|| supervisor.actor_ref().is_terminated(), "/system ends its child that never started");
  assert!(!system.downgrade().drive_until_started(supervisor.actor_ref()), "the supervisor never started");

  assert_gives_up_at_the_limit(&supervisor, limit);
  drop(system.terminate_and_run());
}

// Pekko has no such handle: a system stays as long as anybody refers to it.
#[test]
fn a_stage_of_a_system_that_is_gone_is_refused() {
  let mut system = ActorSystem::new("StageOfNoSystem", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  drop(system.terminate_and_run());
  drop(system);

  let refused = source_stage(&supervisor).err().expect("the system is gone");
  assert_eq!(refused.downcast_ref(), Some(&MaterializerError::ShutDown));
}
