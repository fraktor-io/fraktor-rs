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

//! The dedicated schedulers of the extensions of a system.

use alloc::vec::Vec;
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::scheduler::SystemScheduler;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;

/// The dedicated schedulers of the extensions of a system.
///
/// Each of Pekko's schedulers has a thread (`LightArrayRevolverScheduler.scala:267`).
/// Without threads the driver of the system moves these wheels beside the one of
/// the system. The extensions own them, so this holds them weakly.
pub(crate) struct DedicatedSchedulers {
  /// Keeps the drive of a system without any from taking the lock.
  any: AtomicBool,
  schedulers: LockCell<Vec<Weak<SystemScheduler>>>,
}

impl DedicatedSchedulers {
  pub(crate) fn new() -> Self {
    Self {
      any: AtomicBool::new(false),
      schedulers: LockCell::new(SpinLockFactory.new_lock(), "DedicatedSchedulers::schedulers", Vec::new()),
    }
  }

  /// Adds `scheduler`, and forgets those that are gone.
  pub(crate) fn add(&self, scheduler: &Arc<SystemScheduler>) {
    let added = Arc::downgrade(scheduler);
    self.schedulers.with(|schedulers| {
      schedulers.retain(|known| known.strong_count() > 0);
      schedulers.push(added);
    });
    self.any.store(true, Ordering::Release);
  }

  /// Returns whether the caller is the own thread of one of them, running a task.
  pub(crate) fn is_ticking_here(&self) -> bool {
    self.alive().iter().any(|dedicated| dedicated.as_scheduler().is_ticking_here())
  }

  /// Returns the schedulers that are still there. The caller drops them, and
  /// what they hold, outside the lock.
  pub(crate) fn alive(&self) -> Vec<Arc<SystemScheduler>> {
    if !self.any.load(Ordering::Acquire) {
      return Vec::new();
    }
    let known = self.schedulers.with(|schedulers| schedulers.clone());
    known.iter().filter_map(Weak::upgrade).collect()
  }
}
