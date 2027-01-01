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

//! The execution contexts whose blocking waits may drive one actor system.

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::kernel::execution_host::effective_context_id;

use super::WaitDeadline;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::sync::{LockCell, SetOnce, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "drivers_test.rs"]
mod tests;

/// The name of the context of a host that cannot tell contexts apart.
const NO_CONTEXT: usize = usize::MAX;

/// The execution contexts whose blocking waits may drive one actor system,
/// and the system they drive.
///
/// A ported test asks an actor on its own thread and waits for the reply with
/// `await_result`. The port drives a system from one context at a time, so a
/// wait that only blocked would never let the asked actor run. Pekko has the
/// same situation from the test's point of view: the dispatched actor works in
/// the background while the test blocks. The port keeps the single driver and
/// lets the wait do the driving instead, from the contexts that asked for it
/// with `ActorSystem::attach_wait_driver`.
///
/// Each system keeps its own, so a wait finds the one of the system it waits
/// on: through its recipient for an ask, and through the termination future
/// for a wait for the end. A context is named by the execution host
/// (`ExecutionHost::context_id`); a host that cannot tell contexts apart names
/// them all alike.
pub(crate) struct WaitDrivers {
  system: SetOnce<WeakActorSystem>,
  contexts: LockCell<Vec<usize>>,
}

impl WaitDrivers {
  /// No context drives the system yet.
  pub(crate) fn new() -> Self {
    Self {
      system: SetOnce::new(),
      contexts: LockCell::new(SpinLockFactory.new_lock(), "WaitDrivers::contexts", Vec::new()),
    }
  }

  /// Lets the blocking waits of the calling context drive `system`. Attaching
  /// again from the same context changes nothing.
  pub(crate) fn attach(&self, system: &WeakActorSystem) {
    drop(self.system.set(Box::new(system.clone())));
    let context = current_context();
    self.contexts.with(|contexts| {
      if !contexts.contains(&context) {
        contexts.push(context);
      }
    });
  }

  /// Drives the system until `completed` holds or `deadline` passes, when the
  /// calling context was attached. Returns whether the wait completed; a
  /// context that was not attached does not drive and gets `false`, so the
  /// caller falls back to its own waiting.
  pub(crate) fn drive_until(&self, deadline: WaitDeadline, completed: impl FnMut() -> bool) -> bool {
    let context = current_context();
    if !self.contexts.with(|contexts| contexts.contains(&context)) {
      return false;
    }
    match self.system.get() {
      | Some(system) => deadline.drive(|| system.step_while_waiting(), completed),
      | None => false,
    }
  }
}

/// The name of the calling context.
fn current_context() -> usize {
  effective_context_id(None).unwrap_or(NO_CONTEXT)
}
