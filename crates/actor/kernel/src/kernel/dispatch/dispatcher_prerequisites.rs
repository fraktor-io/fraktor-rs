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

//! What the platform gives the dispatchers of a system that runs on threads.

use alloc::boxed::Box;
use core::fmt;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::WakeSignalFactory;

use crate::kernel::actor::setup::Setup;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::{Arc, SpinLockFactory};

/// What the platform gives the dispatchers of a system whose callers may
/// come from many threads.
///
/// Plays the part of Pekko's `DispatcherPrerequisites`
/// (`AbstractDispatcher.scala`), which hands the dispatchers the platform's
/// `ThreadFactory`. Pekko always runs on the JVM's threads; a fraktor system
/// runs on them only when its setup holds this value. Without it, as in
/// `ActorSystem::new`, the caller drives the system by hand and a call into
/// the system from another thread while one drives it panics with "already
/// borrowed". With it, that call waits for the thread that drives the
/// system, and the one that waited longest goes next.
///
/// A thread that drives one such system and calls into another such system
/// that a second thread drives is still refused, so that two threads never
/// wait for each other.
///
/// It also names the locks the kernel takes for the system's mailboxes, its
/// queues, its actor tree and its shared tables. Many threads take them at
/// once, so a platform whose threads can sleep passes a lock that puts a
/// waiter to sleep; without one the kernel spins (`SpinLockFactory`).
///
/// The last owner of the prerequisites drops both factories. Each goes by itself, also when another one
/// takes its place, and a panic of its `Drop` stays inside.
#[derive(Clone)]
pub struct DispatcherPrerequisites {
  /// Always there, as `locks` is.
  signals: DropOneByOne<Option<Arc<dyn WakeSignalFactory>>>,
  locks: DropOneByOne<Option<Arc<dyn LockFactory>>>,
}

impl DispatcherPrerequisites {
  /// Prerequisites whose waiters sleep on the signals `signals` makes, and
  /// whose locks spin.
  pub fn new(signals: Arc<dyn WakeSignalFactory>) -> Self {
    let locks = Arc::from(Box::new(SpinLockFactory) as Box<dyn LockFactory>);
    Self { signals: DropOneByOne(Some(signals)), locks: DropOneByOne(Some(locks)) }
  }

  /// Returns these prerequisites with the locks of the system made by
  /// `locks`.
  #[must_use]
  pub fn with_lock_factory(self, locks: Arc<dyn LockFactory>) -> Self {
    Self { locks: DropOneByOne(Some(locks)), ..self }
  }

  /// Returns the factory of the locks the kernel takes for the system.
  pub(crate) fn locks(&self) -> &Arc<dyn LockFactory> {
    self.locks.as_ref().expect("nobody takes the factory out")
  }

  /// Returns the factory of the signals the waiters of the system sleep on.
  pub(crate) fn signals(&self) -> &Arc<dyn WakeSignalFactory> {
    self.signals.as_ref().expect("nobody takes the factory out")
  }
}

impl fmt::Debug for DispatcherPrerequisites {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("DispatcherPrerequisites").finish_non_exhaustive()
  }
}

impl Setup for DispatcherPrerequisites {}
