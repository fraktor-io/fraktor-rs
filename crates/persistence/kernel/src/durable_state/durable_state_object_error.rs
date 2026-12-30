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

//! Why a store of objects failed.

use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, serialization::SerializationError};
use fraktor_persistence_port::durable_state::DurableStateError;

/// The failure of a [`DurableStateStore`](super::DurableStateStore).
#[derive(Clone, Debug)]
pub enum DurableStateObjectError {
  /// The plugin failed.
  Store(DurableStateError),
  /// No serializer converts the object.
  Serialization(SerializationError),
}

impl DurableStateObjectError {
  /// Returns whether another writer took the revision.
  #[must_use]
  pub const fn is_revision_conflict(&self) -> bool {
    matches!(self, Self::Store(error) if error.is_revision_conflict())
  }

  /// Returns the failure as an actor raises it, without this enum around it.
  #[must_use]
  pub fn into_actor_error(self) -> ActorError {
    match self {
      | Self::Store(error) => error.into(),
      | Self::Serialization(error) => error.into(),
    }
  }
}

impl fmt::Display for DurableStateObjectError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Store(error) => fmt::Display::fmt(error, formatter),
      | Self::Serialization(error) => fmt::Display::fmt(error, formatter),
    }
  }
}

impl Error for DurableStateObjectError {}

impl From<DurableStateError> for DurableStateObjectError {
  fn from(error: DurableStateError) -> Self {
    Self::Store(error)
  }
}

impl From<SerializationError> for DurableStateObjectError {
  fn from(error: SerializationError) -> Self {
    Self::Serialization(error)
  }
}
