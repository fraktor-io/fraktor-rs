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

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    deploy::LocalScope,
    extension::{ExtensionError, ExtensionId},
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  sync::Arc,
};

use super::SystemMaterializer;
use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  tests::QueueBoundary,
};

struct FailingSystemMaterializerId;

impl ExtensionId for FailingSystemMaterializerId {
  type Ext = SystemMaterializer;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    let invalid = Attributes::none().and_attribute(DispatcherAttribute::new("missing-stream-dispatcher"));
    SystemMaterializer::create_with_attributes(&system.downgrade(), invalid)
  }
}

#[test]
fn guardian_props_uses_internal_dispatcher_and_local_deploy() {
  let props = SystemMaterializer::guardian_props(Attributes::defaults(), None);

  assert_eq!(props.dispatcher(), Some(INTERNAL_DISPATCHER_ID));
  assert_eq!(props.deploy().scope, LocalScope.into());
}

#[test]
fn partial_failure_stops_materializers_guardian_without_leaving_orphan_or_broken_extension() {
  let mut system = ActorSystem::new("SystemMaterializerRollbackSpec", Arc::new(QueueBoundary::new()));
  let initial = SystemMaterializer::get(&system);

  // Stop the eagerly started `/system/Materializers` guardian so the name is free for the
  // partial-failure rollback regression below.
  system.stop(&initial.guardian);
  system.run_until_idle();
  assert!(initial.guardian.is_terminated(), "initial guardian must terminate before rollback test");

  let weak = system.downgrade();
  let invalid = Attributes::none().and_attribute(DispatcherAttribute::new("missing-stream-dispatcher"));
  let first_err = weak
    .register_extension_with(&FailingSystemMaterializerId, |sys| {
      SystemMaterializer::create_with_attributes(sys, invalid.clone())
    })
    .err()
    .expect("start_under_guardian with missing dispatcher must fail");
  assert_eq!(first_err.cause_name(), "ActorCreationError");
  assert!(
    !system.has_extension(&FailingSystemMaterializerId),
    "failed registration must not mark extension as created"
  );

  // Subsequent classic extension lookups return the retained failure rather than broken state.
  let second_err = weak
    .register_extension_with(&FailingSystemMaterializerId, |_| {
      panic!("classic extension registry must return retained failure without re-running factory")
    })
    .err()
    .expect("subsequent lookup must return retained failure");
  assert_eq!(second_err.cause_name(), "ActorCreationError");

  // Drive termination so the rolled-back `/system/Materializers` actor finishes stopping.
  system.run_until_idle();

  // If rollback had left an orphan `/system/Materializers` alive, re-creating with default
  // attributes would fail with `InvalidActorName` (duplicate actor name).
  let recovered = SystemMaterializer::create_with_attributes(&weak, Attributes::defaults())
    .expect("rolled-back /system/Materializers name must be free for clean recreation");
  assert!(
    !recovered.guardian.is_terminated(),
    "fresh /system/Materializers guardian must be alive after clean recreation"
  );

  drop(system.terminate_and_run());
}
