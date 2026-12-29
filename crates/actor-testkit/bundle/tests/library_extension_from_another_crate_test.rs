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
//! Both anonymous and named registrations must reach a system with no explicit startup list.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::{
  kernel::actor::{
    actor_system::ActorSystem,
    extension::{Extension, ExtensionError, ExtensionId},
  },
  library_extension,
};

/// An extension registered from this crate.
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

struct Named;
impl Extension for Named {}

struct NamedId;
impl ExtensionId for NamedId {
  type Ext = Named;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Named, ExtensionError> {
    Ok(Named)
  }
}

library_extension!(pub NAMED => NamedId);

#[test]
fn a_registration_from_another_crate_reaches_a_new_system() {
  let system = ActorSystem::new("another-crate", Arc::new(ChannelBoundary::new()));

  assert!(system.has_extension(&RegisteredHereId));
  assert!(system.has_extension(&NamedId));

  system.terminate();
}
