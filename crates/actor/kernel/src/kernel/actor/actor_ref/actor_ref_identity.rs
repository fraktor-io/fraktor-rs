// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which actor a handle names.

use core::hash::{Hash, Hasher};

use super::{ActorRefKind, ActorUid};
use crate::kernel::{actor::actor_path::ActorPath, executor::ExecutorId};

/// Which actor a handle names, without where its messages go.
///
/// Two identities are equal when they have the same identifier and generation.
/// An unresolved remote reference has neither of its own and compares its path
/// and `uid` instead.
#[derive(Clone)]
pub(crate) struct ActorRefIdentity {
  pub(super) id: u64,
  pub(super) generation: u32,
  pub(super) uid: ActorUid,
  pub(super) path: ActorPath,
  pub(super) owner_executor: Option<ExecutorId>,
  pub(super) detached: bool,
  pub(super) kind: ActorRefKind,
}

impl ActorRefIdentity {
  /// Creates the identity of a reference that names no incarnation yet.
  pub(super) fn new(id: u64, generation: u32, path: ActorPath) -> Self {
    Self {
      id,
      generation,
      uid: ActorUid::UNDEFINED,
      path,
      owner_executor: None,
      detached: false,
      kind: ActorRefKind::Unclassified,
    }
  }
}

impl PartialEq for ActorRefIdentity {
  fn eq(&self, other: &Self) -> bool {
    match (self.kind == ActorRefKind::Remote, other.kind == ActorRefKind::Remote) {
      | (true, true) => self.path == other.path && self.uid.get() == other.uid.get(),
      | (false, false) => self.id == other.id && self.generation == other.generation,
      | (true, false) | (false, true) => false,
    }
  }
}

impl Eq for ActorRefIdentity {}

impl Hash for ActorRefIdentity {
  fn hash<H: Hasher>(&self, state: &mut H) {
    if self.kind == ActorRefKind::Remote {
      1_u8.hash(state);
      self.path.hash(state);
      self.uid.get().hash(state);
    } else {
      0_u8.hash(state);
      self.id.hash(state);
      self.generation.hash(state);
    }
  }
}
