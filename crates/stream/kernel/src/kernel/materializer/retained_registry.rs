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

//! Active-boundary retention registry owned by `StreamMaterializer`.

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};
use core::{any::Any, mem};

use fraktor_actor_kernel::kernel::sync::SharedU64;
use portable_atomic::Ordering;

use super::RetentionHandle;
use crate::kernel::{
  error::{OneByOne, StreamError},
  stage_actor::StreamSupervisor,
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "retained_registry_test.rs"]
mod tests;

pub(crate) type CleanupFn = Box<dyn FnOnce() + Send>;

/// Ids are unique across all registries, so a boundary keeps its id when it moves.
static NEXT_RETENTION_ID: SharedU64 = SharedU64::new(1);

struct RetainedEntry {
  resource: Arc<dyn Any + Send + Sync>,
  on_shutdown: Option<CleanupFn>,
  handle: Arc<RetentionHandle>,
}

impl RetainedEntry {
  /// Lets the boundary go without its hook. The hook for the shutdown may own the subscriber of the user, and the
  /// resource its publisher.
  fn release(self) {
    let Self { resource, on_shutdown, handle: _ } = self;
    StreamError::run_cleanup(move || on_shutdown);
    StreamError::run_cleanup(move || resource);
  }
}

struct RegistryState {
  shutdown: bool,
  /// The supervisor whose registry took over the boundaries of this one. It is set for the
  /// registry of a materializer without a supervisor only, so adoptions never form a chain.
  adopter: Option<Arc<StreamSupervisor>>,
  entries: BTreeMap<u64, RetainedEntry>,
}

/// The answer of a registry to a new boundary. A refused entry is handed back so that it is
/// dropped outside the lock.
enum Admission {
  Retained,
  ShutDown(RetainedEntry),
  Adopted(RetainedEntry, Arc<RetainedRegistry>),
}

/// How the attachment of a supervisor ended for the registry of a materializer without one.
pub(crate) enum Migration {
  /// The supervisor owns the boundaries now.
  Adopted,
  /// The registry was shut down before; the supervisor was not touched.
  AlreadyShutDown,
  /// An earlier attachment moved the boundaries to this supervisor, where they stay.
  AlreadyAdopted(Arc<StreamSupervisor>),
}

/// Owns strong references to active materialized stream boundaries until termination, cancel,
/// or materializer shutdown.
///
/// Shutdown state and boundary registration are synchronized under the same [`LockCell`] so
/// `shutdown_all` can never race with concurrent boundary registration. Released entries and
/// hooks always execute strictly outside the lock.
pub(crate) struct RetainedRegistry {
  state: LockCell<RegistryState>,
}

impl RetainedRegistry {
  /// Creates an empty retention registry.
  #[must_use]
  pub(crate) fn new() -> Self {
    Self { state: LockCell::new(RegistryState { shutdown: false, adopter: None, entries: BTreeMap::new() }) }
  }

  /// Atomically retains `resource` with an optional abort hook if the registry is not shut down. A registry
  /// whose boundaries a supervisor adopted passes the boundary on to that supervisor.
  ///
  /// Returns the handle that releases the boundary, or `Err(on_shutdown)` if the registry was
  /// already shut down so the caller can run the cleanup hook strictly outside the lock.
  pub(crate) fn try_retain(
    registry: &Arc<Self>,
    resource: Arc<dyn Any + Send + Sync>,
    on_shutdown: Option<CleanupFn>,
  ) -> Result<Arc<RetentionHandle>, Option<CleanupFn>> {
    let id = NEXT_RETENTION_ID.fetch_add(1, Ordering::Relaxed);
    let handle = Arc::new(RetentionHandle::new(id, Arc::downgrade(registry)));
    let entry = RetainedEntry { resource, on_shutdown, handle: handle.clone() };
    let mut admission = registry.admit(id, entry);
    while let Admission::Adopted(entry, adopter) = admission {
      // Nobody else has the handle yet, so the boundary cannot be released already.
      let _released = handle.relocate(Arc::downgrade(&adopter));
      admission = adopter.admit(id, entry);
    }
    match admission {
      | Admission::ShutDown(mut entry) => Err(entry.on_shutdown.take()),
      | Admission::Retained | Admission::Adopted(..) => Ok(handle),
    }
  }

  fn admit(&self, id: u64, entry: RetainedEntry) -> Admission {
    self.state.with(|st| {
      if let Some(adopter) = &st.adopter {
        return Admission::Adopted(entry, adopter.retained_registry());
      }
      if st.shutdown {
        return Admission::ShutDown(entry);
      }
      st.entries.insert(id, entry);
      Admission::Retained
    })
  }

  /// Removes `id` from the registry and drops the resource outside the lock.
  pub(crate) fn release(&self, id: u64) {
    if let Some(removed) = self.state.with(|st| st.entries.remove(&id)) {
      removed.release();
    }
  }

  /// Marks the registry shut down and aborts/clears all retained boundaries strictly outside the
  /// lock. A registry whose boundaries a supervisor adopted returns that supervisor instead, which
  /// the caller shuts down.
  ///
  /// Each abort hook runs through the execution host's `catch`, so a downstream `on_error` that
  /// panics does not keep the other boundaries from being aborted, as each Pekko stream actor
  /// aborts on its own (`ActorGraphInterpreter.scala:887-912,1063-1080`). The panic is discarded
  /// without a log, as `tryAbort` gives up on an error raised by the abort itself
  /// (`ActorGraphInterpreter.scala:906-909`), so `shutdown_all` returns. Boundary callbacks can
  /// report failures through `Result` on every host, including those without unwinding.
  pub(crate) fn shutdown_all(&self) -> Option<Arc<StreamSupervisor>> {
    let (adopter, entries) = self.state.with(|st| {
      st.shutdown = st.adopter.is_none();
      (st.adopter.clone(), mem::take(&mut st.entries))
    });
    abort_entries(entries);
    adopter
  }

  /// Moves the boundaries of `source`, the registry of a materializer without a supervisor, into
  /// the registry of `supervisor`, and records the adoption in `source` for the clones of that
  /// materializer. The boundaries are aborted when `supervisor` already shut down.
  pub(crate) fn migrate_into(source: &Self, supervisor: &StreamSupervisor) -> Migration {
    let mut adopter = Some(Arc::new(supervisor.clone()));
    let drained = source.state.with(|st| {
      if let Some(earlier) = &st.adopter {
        return Err(Migration::AlreadyAdopted(earlier.clone()));
      }
      if st.shutdown {
        return Err(Migration::AlreadyShutDown);
      }
      st.adopter = adopter.take();
      Ok(mem::take(&mut st.entries))
    });
    match drained {
      | Ok(entries) => {
        Self::adopt(&supervisor.retained_registry(), entries);
        Migration::Adopted
      },
      | Err(refused) => refused,
    }
  }

  /// Takes over `entries` of another registry.
  fn adopt(target: &Arc<Self>, mut entries: BTreeMap<u64, RetainedEntry>) {
    let handles: Vec<(u64, Arc<RetentionHandle>)> =
      entries.iter().map(|(id, entry)| (*id, entry.handle.clone())).collect();
    target.state.with(|st| {
      if !st.shutdown {
        st.entries.append(&mut entries);
      }
    });
    for (id, handle) in handles {
      if handle.relocate(Arc::downgrade(target)) {
        target.release(id);
      }
    }
    abort_entries(entries);
  }

  /// Returns the supervisor that adopted the boundaries of this registry, if any.
  #[must_use]
  pub(crate) fn adopter(&self) -> Option<Arc<StreamSupervisor>> {
    self.state.with(|st| st.adopter.clone())
  }

  /// Returns the number of currently retained active boundaries.
  #[must_use]
  pub(crate) fn len(&self) -> usize {
    self.state.with(|st| st.entries.len())
  }
}

impl Drop for RetainedRegistry {
  fn drop(&mut self) {
    self.state.with(|st| mem::take(&mut st.entries)).into_values().for_each(RetainedEntry::release);
  }
}

fn abort_entries(entries: BTreeMap<u64, RetainedEntry>) {
  let mut resources: Vec<Arc<dyn Any + Send + Sync>> = Vec::new();
  let mut hooks: Vec<CleanupFn> = Vec::new();
  for entry in entries.into_values() {
    hooks.extend(entry.on_shutdown);
    resources.push(entry.resource);
  }
  hooks.into_iter().for_each(StreamError::run_cleanup);
  OneByOne::release(resources);
}
