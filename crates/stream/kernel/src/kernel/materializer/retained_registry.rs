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
use core::any::Any;

use fraktor_actor_port::execution_host;

use crate::kernel::sync::{Arc, LockCell};

use core::mem;

#[cfg(test)]
#[path = "retained_registry_test.rs"]
mod tests;

pub(crate) type CleanupFn = Box<dyn FnOnce() + Send>;
pub(crate) type TimeoutFn = Arc<dyn Fn(u64) + Send + Sync>;

struct RetainedEntry {
  resource: Arc<dyn Any + Send + Sync>,
  on_shutdown: Option<CleanupFn>,
  on_release: Option<CleanupFn>,
  on_timeout: Option<TimeoutFn>,
}

struct RegistryState {
  next_id: u64,
  shutdown: bool,
  elapsed_millis: u64,
  entries: BTreeMap<u64, RetainedEntry>,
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
      state: LockCell::new(RegistryState { next_id: 1, shutdown: false, elapsed_millis: 0, entries: BTreeMap::new() }),
    }
  }

  /// Atomically retains `resource` with optional hooks if the registry is not shut down.
  ///
  /// Returns `Ok(id)` on registration, or `Err((on_shutdown, on_release))` if the registry
  /// was already shut down so the caller can run cleanup hooks strictly outside the lock.
  pub(crate) fn try_retain_with_hooks(
    &self,
    resource: Arc<dyn Any + Send + Sync>,
    on_shutdown: Option<CleanupFn>,
    on_release: Option<CleanupFn>,
    on_timeout: Option<TimeoutFn>,
  ) -> Result<u64, (Option<CleanupFn>, Option<CleanupFn>)> {
    let mut pending = Some(RetainedEntry { resource, on_shutdown, on_release, on_timeout });
    let (outcome, prev) = self.state.with(|st| {
      if st.shutdown {
        return (None, None);
      }
      let id = st.next_id;
      st.next_id = st.next_id.wrapping_add(1);
      if st.next_id == 0 {
        st.next_id = 1;
      }
      let prev = pending.take().and_then(|res| st.entries.insert(id, res));
      (Some(id), prev)
    });
    drop(prev);
    if let Some(id) = outcome {
      drop(pending);
      Ok(id)
    } else if let Some(mut entry) = pending {
      let sh = entry.on_shutdown.take();
      let rel = entry.on_release.take();
      drop(entry);
      Err((sh, rel))
    } else {
      Err((None, None))
    }
  }

  /// Removes `id` from the registry, invokes `on_release`, and drops the resource outside the lock.
  pub(crate) fn release(&self, id: u64) {
    let removed = self.state.with(|st| st.entries.remove(&id));
    if let Some(mut entry) = removed {
      if let Some(on_release) = entry.on_release.take() {
        on_release();
      }
      drop(entry);
    }
  }

  /// Marks the registry shut down and aborts/clears all retained boundaries strictly outside the lock.
  ///
  /// Each abort hook runs through the execution host's `catch`, so a downstream `on_error` that
  /// panics does not keep the other boundaries from being aborted, as each Pekko stream actor
  /// aborts on its own (`ActorGraphInterpreter.scala:887-912,1063-1080`). The panic is discarded
  /// without a log, as `tryAbort` gives up on an error raised by the abort itself
  /// (`ActorGraphInterpreter.scala:906-909`), so `shutdown_all` returns. A host that catches
  /// nothing (`no_std`) unwinds from the first panicking hook.
  pub(crate) fn shutdown_all(&self) {
    let entries = self.state.with(|st| {
      st.shutdown = true;
      mem::take(&mut st.entries)
    });
    let mut hooks: Vec<CleanupFn> = Vec::new();
    let mut releases: Vec<CleanupFn> = Vec::new();
    let mut resources: Vec<Arc<dyn Any + Send + Sync>> = Vec::new();
    for (_id, mut entry) in entries {
      if let Some(h) = entry.on_shutdown.take() {
        hooks.push(h);
      }
      if let Some(r) = entry.on_release.take() {
        releases.push(r);
      }
      resources.push(entry.resource);
    }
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
    for rel in releases {
      rel();
    }
    drop(resources);
  }

  /// Moves the time of the subscription timeouts to `elapsed_millis`, unless it is later already,
  /// and evaluates all registered timeout hooks at `elapsed_millis` outside the lock.
  pub(crate) fn advance_timeouts(&self, elapsed_millis: u64) {
    let hooks: Vec<TimeoutFn> = self.state.with(|st| {
      st.elapsed_millis = st.elapsed_millis.max(elapsed_millis);
      st.entries.values().filter_map(|e| e.on_timeout.clone()).collect()
    });
    for hook in hooks {
      hook(elapsed_millis);
    }
  }

  /// Returns the latest time that [`advance_timeouts`](Self::advance_timeouts) was given.
  #[must_use]
  pub(crate) fn elapsed_millis(&self) -> u64 {
    self.state.with(|st| st.elapsed_millis)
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
