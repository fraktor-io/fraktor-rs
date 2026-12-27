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

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef, actor_system::ActorSystem, extension::ExtensionCreationTimeout,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  operators::OverflowStrategy,
  stage::StageLogic,
  stage_actor::{StageActorError, StreamSupervisor},
};

use crate::gated_executor::GatedExecutor;
use crate::system_materializer_guardian_mbt_test::dilated;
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
    (system, supervisor.actor_ref().path().clone(), stage)
  });

  let (_logic, reference) = stage.expect("the supervisor has its cell now");
  assert_eq!(reference.path().parent(), path, "the reference is below the supervisor");
  assert_eq!(system.resolve_actor_ref(&reference.path()), reference);
}

// GraphStage.scala:322-324
#[test]
fn a_stage_waits_no_longer_than_the_creation_timeout_of_the_system() {
  let internal = GatedExecutor::new();
  let limit = dilated(Duration::from_millis(200));
  let setup = internal.setup().with_setup(ExtensionCreationTimeout::new(limit));
  let mut system = ActorSystem::with_setup("StageGivesUp", Arc::new(ChannelBoundary::new()), setup);
  internal.hold();
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");

  let refused = source_stage(&supervisor).err().expect("the supervisor has no cell");
  internal.release();

  assert_eq!(refused.downcast_ref(), Some(&StageActorError::SupervisorTimedOut(limit)));
  drop(system.terminate_and_run());
}
