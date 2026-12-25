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

//! Release handle of a boundary retained by a `RetainedRegistry`.

use core::mem;

use super::RetainedRegistry;
use crate::kernel::sync::{LockCell, Weak};

#[cfg(test)]
#[path = "retention_handle_test.rs"]
mod tests;

struct RetentionOwner {
  registry: Weak<RetainedRegistry>,
  released: bool,
}

/// Releases one retained boundary from the registry that owns it now, also after the boundary
/// moved into the registry of a supervisor.
pub(crate) struct RetentionHandle {
  id: u64,
  owner: LockCell<RetentionOwner>,
}

impl RetentionHandle {
  /// Creates the handle of the boundary `id` owned by `registry`.
  #[must_use]
  pub(crate) fn new(id: u64, registry: Weak<RetainedRegistry>) -> Self {
    Self { id, owner: LockCell::new(RetentionOwner { registry, released: false }) }
  }

  /// Removes the boundary from its registry and drops it outside the locks.
  pub(crate) fn release(&self) {
    let registry = self.owner.with(|owner| {
      owner.released = true;
      owner.registry.clone()
    });
    if let Some(registry) = registry.upgrade() {
      registry.release(self.id);
    }
  }

  /// Makes `registry` the owner of the boundary. Returns `true` when the boundary was released
  /// before, possibly while it was in neither registry, so that the caller removes it from
  /// `registry`.
  #[must_use]
  pub(crate) fn relocate(&self, registry: Weak<RetainedRegistry>) -> bool {
    let (previous, released) = self.owner.with(|owner| (mem::replace(&mut owner.registry, registry), owner.released));
    drop(previous);
    released
  }
}
