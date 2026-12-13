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

//! Expands `fraktor_actor_kernel::library_extension!` in a crate that does not
//! depend on linkme.
//!
//! fraktor-testkit lists only fraktor-actor among the crates the macro's
//! expansion could name, so the expansion compiles only through the paths
//! of fraktor-actor itself (#277, #1044). The test then checks that the
//! registration reaches a system the test creates with nothing listed.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};

/// An extension registered from this crate.
use fraktor_actor_kernel::library_extension;
struct RegisteredHere;

impl Extension for RegisteredHere {}

/// The id of [`RegisteredHere`].
struct RegisteredHereId;

impl ExtensionId for RegisteredHereId {
  type Ext = RegisteredHere;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<RegisteredHere, ExtensionError> {
    Ok(RegisteredHere)
  }
}

library_extension!(RegisteredHereId);

#[test]
fn a_registration_from_another_crate_reaches_a_new_system() {
  let system = ActorSystem::new("another-crate", Arc::new(ChannelBoundary::new()));

  assert!(system.has_extension(&RegisteredHereId));

  system.terminate();
}
