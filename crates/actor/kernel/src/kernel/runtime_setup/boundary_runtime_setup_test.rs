// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`BoundaryRuntimeSetup`](super::BoundaryRuntimeSetup).

use alloc::format;
use alloc::string::ToString;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::runtime_setup::{BoundaryRuntimeSetup, RuntimeSource};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

#[test]
fn prepare_gives_the_boundary_and_the_setup_away_once() {
  let boundary: Arc<dyn ShardBoundary> = Arc::new(ChannelBoundary::new());
  let runtime = BoundaryRuntimeSetup::new(boundary.clone());

  let prepared = runtime.prepare(ActorSystemSetup::empty().with_setup(BootstrapSetup::new())).ok();
  let (prepared, setup) = prepared.expect("the first system takes the boundary").into_parts();
  assert!(Arc::ptr_eq(&prepared, &boundary));
  assert!(setup.get::<BootstrapSetup>().is_some());
  drop(prepared);
  assert_eq!(Arc::strong_count(&boundary), 1, "the setup still holds the boundary");

  let error = runtime.prepare(ActorSystemSetup::empty()).err().expect("the boundary is gone");
  assert!(error.to_string().contains("already belongs to another system"));
}

#[test]
fn a_clone_of_the_set_shares_the_boundary() {
  let setup = ActorSystemSetup::from(BoundaryRuntimeSetup::new(Arc::new(ChannelBoundary::new())));
  let _system = ActorSystem::create_with_setup("first", setup.clone()).expect("the first system starts");

  let error = ActorSystem::try_create_with_setup("second", setup).expect_err("the boundary belongs to the first");
  assert!(error.to_string().contains("already belongs to another system"));
}

#[test]
fn a_refused_name_leaves_the_boundary_to_the_next_system() {
  let setup = ActorSystemSetup::from(BoundaryRuntimeSetup::new(Arc::new(ChannelBoundary::new())));
  let refused = setup.clone();
  let error = ActorSystem::create_with_setup("not a name", refused).expect_err("the name is refused");
  assert!(error.to_string().contains("invalid ActorSystem name"), "{error}");

  let system = ActorSystem::create_with_setup("named", setup).expect("the boundary is unused");
  assert_eq!(system.name(), "named");
}

#[test]
fn debug_names_the_setup_alone() {
  let setup = BoundaryRuntimeSetup::new(Arc::new(ChannelBoundary::new()));
  assert_eq!(format!("{setup:?}"), "BoundaryRuntimeSetup { .. }");
}
