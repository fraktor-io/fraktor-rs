// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! In-memory state machine for registering, cancelling, and executing process
//! shutdown hooks.

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec::Vec};
use core::{
  any::Any,
  cell::Cell,
  mem::{self, ManuallyDrop},
  panic::AssertUnwindSafe,
};
use std::{
  panic,
  sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
  thread,
};

use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId};

#[cfg(test)]
#[path = "shutdown_hook_registry_test.rs"]
mod tests;

thread_local! {
  static RUNNING_HOOK: Cell<bool> = const { Cell::new(false) };
}

struct RegisteredHook {
  name: String,
  hook: Box<dyn FnOnce() + Send + 'static>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
  Open,
  Running,
  Completed,
}

struct RegistryState {
  next_id: u64,
  phase: Phase,
  hooks: BTreeMap<ShutdownHookId, RegisteredHook>,
}

impl RegistryState {
  const fn new() -> Self {
    Self { next_id: 1, phase: Phase::Open, hooks: BTreeMap::new() }
  }
}

/// Thread-safe registry of one-shot shutdown hooks.
///
/// Tracks whether process shutdown has begun so that subsequent `add_hook` and
/// `remove_hook` calls fail with [`ShutdownHookError::ShutdownInProgress`] and
/// registered hooks run at most once. Hooks are always dropped or executed
/// outside the internal mutex to avoid lock-order inversions and reentrancy
/// deadlocks.
pub(crate) struct ShutdownHookRegistry {
  state: Mutex<RegistryState>,
  completed: Condvar,
}

impl ShutdownHookRegistry {
  pub(crate) const fn new() -> Self {
    Self { state: Mutex::new(RegistryState::new()), completed: Condvar::new() }
  }

  fn lock_state(&self) -> MutexGuard<'_, RegistryState> {
    self.state.lock().unwrap_or_else(PoisonError::into_inner)
  }

  pub(crate) fn add_hook(
    &self,
    name: &str,
    hook: Box<dyn FnOnce() + Send + 'static>,
  ) -> Result<ShutdownHookId, ShutdownHookError> {
    let mut state = self.lock_state();
    if state.phase != Phase::Open {
      drop(state);
      drop(hook);
      return Err(ShutdownHookError::ShutdownInProgress);
    }
    let id = ShutdownHookId::new(state.next_id);
    state.next_id = state.next_id.saturating_add(1);
    let replaced = state.hooks.insert(id, RegisteredHook { name: String::from(name), hook });
    drop(state);
    drop(replaced);
    Ok(id)
  }

  pub(crate) fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    let mut state = self.lock_state();
    if state.phase != Phase::Open {
      drop(state);
      return Err(ShutdownHookError::ShutdownInProgress);
    }
    let removed = state.hooks.remove(&id);
    drop(state);
    let existed = removed.is_some();
    drop(removed);
    Ok(existed)
  }

  /// Starts shutdown and runs all currently registered hooks once.
  ///
  /// Returns `true` if this call initiated the shutdown transition, or `false`
  /// if shutdown had already begun. Every registered hook runs on a dedicated
  /// thread (mirroring JVM `Runtime.addShutdownHook`,
  /// `actor/CoordinatedShutdown.scala:380-383, 831-842`) and this call waits
  /// for all of them to finish. A later call made while those hooks run blocks
  /// until they finish, as `Runtime.exit` does once shutdown hooks are running,
  /// unless it comes from inside a running hook, which would otherwise wait on
  /// itself.
  ///
  /// A hook whose worker thread cannot be spawned falls back to running on the
  /// calling thread, so hooks must not wait for one another: a hook that does
  /// could keep shutdown in the running phase indefinitely.
  pub(crate) fn run_hooks(&self) -> bool {
    let mut state = self.lock_state();
    if state.phase != Phase::Open {
      if !RUNNING_HOOK.try_with(Cell::get).unwrap_or(false) {
        while state.phase == Phase::Running {
          state = self.completed.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
      }
      return false;
    }
    state.phase = Phase::Running;
    let drained = mem::take(&mut state.hooks);
    drop(state);

    run_concurrently(drained.into_values());

    self.lock_state().phase = Phase::Completed;
    self.completed.notify_all();
    true
  }
}

fn run_concurrently(entries: impl Iterator<Item = RegisteredHook>) {
  let mut handles = Vec::new();
  let mut fallback = Vec::new();
  for entry in entries {
    let slot = Arc::new(Mutex::new(Some(entry.hook)));
    let worker_slot = Arc::clone(&slot);
    // The name is diagnostic only, and `Builder::spawn` panics on an interior NUL.
    let builder = thread::Builder::new().name(entry.name.replace('\0', ""));
    match builder.spawn(move || {
      let taken = worker_slot.lock().unwrap_or_else(PoisonError::into_inner).take();
      if let Some(hook) = taken {
        run_isolated(hook);
      }
    }) {
      | Ok(handle) => handles.push(handle),
      | Err(_) => {
        let taken = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(hook) = taken {
          fallback.push(hook);
        }
      },
    }
  }

  for hook in fallback {
    run_isolated(hook);
  }
  for handle in handles {
    discard_unwind(handle.join());
  }
}

fn set_running_hook(running: bool) {
  if let Ok(()) = RUNNING_HOOK.try_with(|flag| flag.set(running)) {}
}

fn run_isolated(hook: Box<dyn FnOnce() + Send + 'static>) {
  set_running_hook(true);
  discard_unwind(panic::catch_unwind(AssertUnwindSafe(hook)));
  set_running_hook(false);
}

/// Discards a caught panic, whose payload may panic again while it drops.
fn discard_unwind<T>(outcome: Result<T, Box<dyn Any + Send>>) {
  if let Err(payload) = outcome {
    if let Err(drop_failure) = panic::catch_unwind(AssertUnwindSafe(|| drop(payload))) {
      let _leaked = ManuallyDrop::new(drop_failure);
    }
  }
}
