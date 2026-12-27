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

//! The ID of the extension that keeps ephemeral states.

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::ephemeral_states::EphemeralStates;

/// Finds the [`EphemeralStates`] of an actor system.
pub(super) struct EphemeralStatesId;

impl ExtensionId for EphemeralStatesId {
  type Ext = EphemeralStates;

  fn create_extension(&self, _: &mut ActorSystem) -> Result<EphemeralStates, ExtensionError> {
    Ok(EphemeralStates::default())
  }
}
