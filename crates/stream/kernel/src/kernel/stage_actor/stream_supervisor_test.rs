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

extern crate std;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem, deploy::LocalScope, supervision::SupervisorStrategy, Props,
};
use portable_atomic::AtomicBool;

use super::{StreamSupervisor, SupervisorAborts};
use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  error::MaterializerError,
  materializer::RetainedRegistry,
  sync::{Arc, LockCell},
  tests::QueueBoundary,
};

#[test]
fn supervisor_props_sets_local_deploy_dispatcher_and_stream_mailbox() {
  let default_props = StreamSupervisor::supervisor_props(
    &Attributes::defaults(),
    Arc::new(LockCell::new(SupervisorAborts::new())),
    Arc::new(AtomicBool::new(false)),
    Arc::new(RetainedRegistry::new()),
  );
  assert_eq!(default_props.deploy().scope, LocalScope.into());
  assert_eq!(default_props.dispatcher(), Some(DispatcherAttribute::DEFAULT_DISPATCHER));
  assert_eq!(default_props.mailbox(), Some(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME));

  let custom_attributes = Attributes::none().and_attribute(DispatcherAttribute::new("custom-stream-dispatcher"));
  let custom_props = StreamSupervisor::supervisor_props(
    &custom_attributes,
    Arc::new(LockCell::new(SupervisorAborts::new())),
    Arc::new(AtomicBool::new(false)),
    Arc::new(RetainedRegistry::new()),
  );
  assert_eq!(custom_props.deploy().scope, LocalScope.into());
  assert_eq!(custom_props.dispatcher(), Some("custom-stream-dispatcher"));
  assert_eq!(custom_props.mailbox(), Some(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME));
}

// GraphStage.scala:315-336, Children.scala:81-95. Only here, where nobody but the caller could run the
// parent, the refusal comes at once: a `no_std` constraint. `stage_actor_cell_test` has the case on threads.
#[test]
fn by_hand_a_supervisor_that_never_starts_refuses_a_stage_at_once() {
  let mut system = ActorSystem::new("StageOfNoSupervisor", Arc::new(QueueBoundary::new()));
  let grandparent = system.actor_of(Props::empty());
  let weak = system.downgrade();
  let strategy = SupervisorStrategy::default_strategy();
  let parent = weak.try_spawn_child(&grandparent, Props::empty(), Some("parent"), strategy).expect("parent");
  system.run_until_idle();

  // The stop of a nested actor is queued directly, so it is ahead of `Supervise`.
  system.stop(&parent);
  let supervisor = StreamSupervisor::start_under_guardian(&weak, &parent, &Attributes::defaults()).expect("supervisor");

  let refused = supervisor.try_register_function_ref("stage", "stage", |_, _| {}).expect_err("there is no cell");
  assert_eq!(refused.downcast_ref(), Some(&MaterializerError::ShutDown));
  assert!(supervisor.actor_ref().is_terminated());
  assert!(system.terminate_and_run().is_completed(), "no reference holds up the end of the system");
}
