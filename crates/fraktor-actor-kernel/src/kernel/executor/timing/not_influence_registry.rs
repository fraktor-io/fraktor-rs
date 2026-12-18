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

use alloc::collections::BTreeSet;
use core::any::TypeId;
use core::mem;

use fraktor_actor_port::sync::LockFactory;
use portable_atomic::{AtomicUsize, Ordering};

use super::not_influence_snapshot::NotInfluenceSnapshot;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

/// The payload types registered as `NotInfluenceReceiveTimeout`.
///
/// A type is only ever added, so each registration publishes a new
/// immutable set and advances the generation. A reader that keeps a
/// [`NotInfluenceSnapshot`] of the current generation looks a type up
/// without taking the lock.
pub(in super::super) struct NotInfluenceRegistry {
  generation: AtomicUsize,
  types: LockCell<Arc<BTreeSet<TypeId>>>,
}

impl NotInfluenceRegistry {
  pub(in super::super) fn new() -> Self {
    Self {
      generation: AtomicUsize::new(NotInfluenceSnapshot::EMPTY_GENERATION),
      types: LockCell::new(
        SpinLockFactory.new_lock(),
        "SharedTables::not_influence_receive_timeout",
        Arc::new(BTreeSet::new()),
      ),
    }
  }

  /// Adds `id`; a type already registered changes nothing.
  pub(in super::super) fn register(&self, id: TypeId) {
    let replaced = self.types.with(|types| {
      if types.contains(&id) {
        return None;
      }
      let mut next = BTreeSet::clone(types);
      next.insert(id);
      let previous = mem::replace(types, Arc::new(next));
      self.generation.fetch_add(1, Ordering::Release);
      Some(previous)
    });
    drop(replaced);
  }

  /// Returns whether `id` is registered, reading the current set.
  pub(in super::super) fn contains(&self, id: TypeId) -> bool {
    self.types.with(|types| types.contains(&id))
  }

  /// Returns whether `id` is registered, looking it up in `snapshot`, which
  /// is brought to the current generation first when a registration has
  /// happened since it was taken.
  pub(in super::super) fn contains_in(&self, snapshot: &mut NotInfluenceSnapshot, id: TypeId) -> bool {
    if !snapshot.is_at(self.generation.load(Ordering::Acquire)) {
      *snapshot =
        self.types.with(|types| NotInfluenceSnapshot::new(self.generation.load(Ordering::Acquire), Arc::clone(types)));
    }
    snapshot.contains(id)
  }
}
