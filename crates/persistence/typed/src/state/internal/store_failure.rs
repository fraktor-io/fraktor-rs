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
