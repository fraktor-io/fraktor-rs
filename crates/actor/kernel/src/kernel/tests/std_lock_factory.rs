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

//! The kernel tests' lock on `std::sync::Mutex`.
//!
//! The kernel does not depend on the adaptor, not even in its tests (#931), so
//! the tests carry their own copy of the standard lock.

extern crate std;

use alloc::boxed::Box;
use std::sync::Mutex;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::sync::RawLock;

/// Makes locks on `std::sync::Mutex`, which put a waiting thread to sleep.
use std::sync::TryLockError;
pub(crate) struct StdLockFactory;

impl LockFactory for StdLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(StdRawLock(Mutex::new(())))
  }
}

struct StdRawLock(Mutex<()>);

// SAFETY: `Mutex` lets one guard live at a time and runs `section` once under
// it, and it orders the sections as any mutex does. The guard is dropped when
// `section` unwinds, which unlocks, and the poison that the unwind leaves is
// ignored.
unsafe impl RawLock for StdRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let _guard = match self.0.try_lock() {
      | Ok(guard) => guard,
      | Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
      | Err(TryLockError::WouldBlock) => return false,
    };
    section();
    true
  }
}
