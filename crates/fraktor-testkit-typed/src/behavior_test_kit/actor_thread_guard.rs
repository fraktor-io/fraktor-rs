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

//! RAII guard that clears the active actor thread of a `StubbedActorContext`.

use std::{
  sync::{Arc, Mutex, PoisonError},
  thread::ThreadId,
};

/// Clears the current actor thread when a `BehaviorTestKit` turn finishes or
/// unwinds.
///
/// Mirrors the `try { context.setCurrentActorThread(); ... } finally {
/// context.clearCurrentActorThread() }` scope in `BehaviorTestKitImpl.scala`.
pub(crate) struct ActorThreadGuard {
  current_actor_thread: Arc<Mutex<Option<ThreadId>>>,
}

impl ActorThreadGuard {
  /// Creates a guard that clears `current_actor_thread` on drop.
  pub(crate) fn new(current_actor_thread: Arc<Mutex<Option<ThreadId>>>) -> Self {
    Self { current_actor_thread }
  }
}

impl Drop for ActorThreadGuard {
  fn drop(&mut self) {
    let mut guard = self.current_actor_thread.lock().unwrap_or_else(PoisonError::into_inner);
    *guard = None;
  }
}
