// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The id of the lease provider.

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::LeaseProvider;

/// The id under which an actor system keeps its [`LeaseProvider`].
pub struct LeaseProviderExtension;

impl ExtensionId for LeaseProviderExtension {
  type Ext = LeaseProvider;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<LeaseProvider, ExtensionError> {
    Ok(LeaseProvider::new(&system.downgrade()))
  }
}
