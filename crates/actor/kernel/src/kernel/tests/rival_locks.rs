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

//! Locks that let another thread go first, for what comes between two sections
//! of a test's own thread, and after the last one.

use alloc::boxed::Box;
use core::cell::Cell;
use std::sync::Mutex;
use std::thread_local;

use super::StdLockFactory;
use crate::kernel::sync::Arc;
use fraktor_actor_port::sync::{LockFactory, RawLock};

thread_local! {
  /// How many of these locks this thread holds.
  static HELD: Cell<usize> = const { Cell::new(0) };
}

/// What the other thread does while the asking one holds none of the locks. It
/// is asked before and after every section until it answers that it is done.
pub(crate) type Rival = Arc<Mutex<Option<Box<dyn FnMut() -> bool + Send>>>>;

/// Makes locks that let the rival run while nobody holds them.
pub(crate) struct RivalLocks(pub(crate) Rival);

impl LockFactory for RivalLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(RivalLock { lock: StdLockFactory.new_lock(), rival: Arc::clone(&self.0) })
  }
}

struct RivalLock {
  lock: Box<dyn RawLock>,
  rival: Rival,
}

impl RivalLock {
  /// Asks the rival, unless this thread is inside another section. The rival is
  /// out of its place meanwhile, because it takes locks itself.
  fn let_the_rival_in(&self) {
    if HELD.get() > 0 {
      return;
    }
    let step = self.rival.lock().unwrap().take();
    if let Some(mut step) = step {
      if !step() {
        *self.rival.lock().unwrap() = Some(step);
      }
    }
  }
}

/// Counts a lock while this thread may hold it, also when the section panics.
struct Held;

impl Held {
  fn new() -> Self {
    HELD.set(HELD.get() + 1);
    Self
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    HELD.set(HELD.get() - 1);
  }
}

// SAFETY: `lock` keeps the contract; the rival runs before and after the
// section, while this call does not hold the lock.
unsafe impl RawLock for RivalLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.let_the_rival_in();
    let held = Held::new();
    self.lock.lock(section);
    drop(held);
    self.let_the_rival_in();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.let_the_rival_in();
    let held = Held::new();
    let was_free = self.lock.try_lock(section);
    drop(held);
    self.let_the_rival_in();
    was_free
  }
}
