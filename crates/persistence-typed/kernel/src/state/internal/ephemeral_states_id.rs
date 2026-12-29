// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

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
