// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Why a write failed.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_persistence_port::durable_state::DurableStateError;

/// The error of a write, and whether another writer was faster.
#[derive(Clone, Debug)]
pub(super) struct StoreFailure {
  pub(super) cause: ActorError,
  pub(super) is_revision_conflict: bool,
}

impl From<DurableStateError> for StoreFailure {
  fn from(error: DurableStateError) -> Self {
    Self { is_revision_conflict: error.is_revision_conflict(), cause: error.into() }
  }
}

impl From<ActorError> for StoreFailure {
  fn from(cause: ActorError) -> Self {
    Self { cause, is_revision_conflict: false }
  }
}
