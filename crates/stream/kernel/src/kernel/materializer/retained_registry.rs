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
use fraktor_actor_port::execution_host;
use portable_atomic::Ordering;

use super::RetentionHandle;
use crate::kernel::{
  stage_actor::StreamSupervisor,
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "retained_registry_test.rs"]
mod tests;

pub(crate) type CleanupFn = Box<dyn FnOnce() + Send>;
/// Evaluates the subscription timeout of a boundary that waited for the given milliseconds.
pub(crate) type TimeoutFn = Arc<dyn Fn(u64) + Send + Sync>;

/// Ids are unique across all registries, so a boundary keeps its id when it moves.
static NEXT_RETENTION_ID: SharedU64 = SharedU64::new(1);

struct RetainedEntry {
  resource: Arc<dyn Any + Send + Sync>,
  on_shutdown: Option<CleanupFn>,
  on_timeout: Option<TimeoutFn>,
  /// The time of the owning registry at which the boundary had waited for 0 milliseconds.
  created_at: u64,
  handle: Arc<RetentionHandle>,
}

struct RegistryState {
  shutdown: bool,
  /// The supervisor whose registry took over the boundaries of this one. It is set for the
  /// registry of a materializer without a supervisor only, so adoptions never form a chain.
  adopter: Option<Arc<StreamSupervisor>>,
  elapsed_millis: u64,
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
    Self {
      state: LockCell::new(RegistryState {
        shutdown: false,
        adopter: None,
        elapsed_millis: 0,
        entries: BTreeMap::new(),
      }),
    }
  }

  /// Atomically retains `resource` with optional hooks if the registry is not shut down. A registry
  /// whose boundaries a supervisor adopted passes the boundary on to that supervisor.
  ///
  /// Returns the handle that releases the boundary, or `Err(on_shutdown)` if the registry was
  /// already shut down so the caller can run the cleanup hook strictly outside the lock.
  pub(crate) fn try_retain_with_hooks(
    registry: &Arc<Self>,
    resource: Arc<dyn Any + Send + Sync>,
    on_shutdown: Option<CleanupFn>,
    on_timeout: Option<TimeoutFn>,
  ) -> Result<Arc<RetentionHandle>, Option<CleanupFn>> {
    let id = NEXT_RETENTION_ID.fetch_add(1, Ordering::Relaxed);
    let handle = Arc::new(RetentionHandle::new(id, Arc::downgrade(registry)));
    let entry = RetainedEntry { resource, on_shutdown, on_timeout, created_at: 0, handle: handle.clone() };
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

  fn admit(&self, id: u64, mut entry: RetainedEntry) -> Admission {
    self.state.with(|st| {
      if let Some(adopter) = &st.adopter {
        return Admission::Adopted(entry, adopter.retained_registry());
      }
      if st.shutdown {
        return Admission::ShutDown(entry);
      }
      entry.created_at = st.elapsed_millis;
      st.entries.insert(id, entry);
      Admission::Retained
    })
  }

  /// Removes `id` from the registry and drops the resource outside the lock.
  pub(crate) fn release(&self, id: u64) {
    let removed = self.state.with(|st| st.entries.remove(&id));
    drop(removed);
  }

  /// Marks the registry shut down and aborts/clears all retained boundaries strictly outside the
  /// lock. A registry whose boundaries a supervisor adopted returns that supervisor instead, which
  /// the caller shuts down.
  ///
  /// Each abort hook runs through the execution host's `catch`, so a downstream `on_error` that
  /// panics does not keep the other boundaries from being aborted, as each Pekko stream actor
  /// aborts on its own (`ActorGraphInterpreter.scala:887-912,1063-1080`). The panic is discarded
  /// without a log, as `tryAbort` gives up on an error raised by the abort itself
  /// (`ActorGraphInterpreter.scala:906-909`), so `shutdown_all` returns. A host that catches
  /// nothing (`no_std`) unwinds from the first panicking hook.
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
      Ok((st.elapsed_millis, mem::take(&mut st.entries)))
    });
    match drained {
      | Ok((elapsed_millis, entries)) => {
        Self::adopt(&supervisor.retained_registry(), elapsed_millis, entries);
        Migration::Adopted
      },
      | Err(refused) => refused,
    }
  }

  /// Takes over `entries` of a registry whose time is `source_elapsed`. The time of this registry
  /// never falls behind that time, and each boundary keeps the time it already waited.
  fn adopt(target: &Arc<Self>, source_elapsed: u64, mut entries: BTreeMap<u64, RetainedEntry>) {
    let handles: Vec<(u64, Arc<RetentionHandle>)> =
      entries.iter().map(|(id, entry)| (*id, entry.handle.clone())).collect();
    target.state.with(|st| {
      if st.shutdown {
        return;
      }
      st.elapsed_millis = st.elapsed_millis.max(source_elapsed);
      let shift = st.elapsed_millis - source_elapsed;
      for entry in entries.values_mut() {
        entry.created_at += shift;
      }
      st.entries.append(&mut entries);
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

  /// Moves the time of the subscription timeouts to `elapsed_millis`, unless it is later already,
  /// and evaluates all registered timeout hooks at `elapsed_millis` outside the lock.
  pub(crate) fn advance_timeouts(&self, elapsed_millis: u64) {
    let hooks: Vec<(TimeoutFn, u64)> = self.state.with(|st| {
      st.elapsed_millis = st.elapsed_millis.max(elapsed_millis);
      st.entries.values().filter_map(|e| Some((e.on_timeout.clone()?, e.created_at))).collect()
    });
    for (hook, created_at) in hooks {
      hook(elapsed_millis.saturating_sub(created_at));
    }
  }

  /// Returns the number of currently retained active boundaries.
  #[must_use]
  pub(crate) fn len(&self) -> usize {
    self.state.with(|st| st.entries.len())
  }
}

impl Drop for RetainedRegistry {
  fn drop(&mut self) {
    let entries = self.state.with(|st| mem::take(&mut st.entries));
    drop(entries);
  }
}

fn abort_entries(entries: BTreeMap<u64, RetainedEntry>) {
  let mut hooks: Vec<CleanupFn> = Vec::new();
  let mut resources: Vec<Arc<dyn Any + Send + Sync>> = Vec::new();
  for (_id, mut entry) in entries {
    hooks.extend(entry.on_shutdown.take());
    resources.push(entry.resource);
  }
  run_cleanup_hooks(hooks, resources);
}

fn run_cleanup_hooks(hooks: Vec<CleanupFn>, resources: Vec<Arc<dyn Any + Send + Sync>>) {
  for hook in hooks {
    let mut hook = Some(hook);
    let caught = execution_host().catch(&mut || {
      if let Some(hook) = hook.take() {
        hook();
      }
    });
    if let Err(payload) = caught {
      // The payload is dropped under the host's catch too, so a payload whose `Drop` panics
      // cannot cut the remaining hooks short.
      let mut payload = Some(payload);
      if let Err(drop_failure) = execution_host().catch(&mut || drop(payload.take())) {
        mem::forget(drop_failure);
      }
    }
  }
  drop(resources);
}
