// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

extern crate std;

use self::std::sync::{Mutex, TryLockError};
use alloc::boxed::Box;
use core::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_port::sync::RawLock;

use super::replace_pending;
use crate::kernel::sync::{Arc, LockCell, Weak};

#[derive(Default)]
struct NonReentrantLock(Mutex<()>);

// SAFETY: Mutex serializes sections and drops its guard when they unwind.
unsafe impl RawLock for NonReentrantLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    assert!(self.try_lock(section), "the element destructor reentered a locked WireTap buffer");
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let guard = match self.0.try_lock() {
      | Ok(guard) => guard,
      | Err(TryLockError::Poisoned(error)) => error.into_inner(),
      | Err(TryLockError::WouldBlock) => return false,
    };
    section();
    drop(guard);
    true
  }
}

struct ReenterOnDrop {
  buffer: Weak<LockCell<Option<Self>>>,
  count: Arc<AtomicUsize>,
}

impl Drop for ReenterOnDrop {
  fn drop(&mut self) {
    let buffer = self.buffer.upgrade().expect("the stage still owns its buffer");
    buffer.with(|_| self.count.fetch_add(1, Ordering::Relaxed));
  }
}

#[test]
fn elements_can_reenter_when_overwritten_or_cleared() {
  let buffer = Arc::new(LockCell::with_lock(Box::new(NonReentrantLock::default()), None));
  let weak = Arc::downgrade(&buffer);
  let count = Arc::new(AtomicUsize::new(0));
  let element = || ReenterOnDrop { buffer: weak.clone(), count: count.clone() };
  replace_pending(&buffer, Some(element()));
  replace_pending(&buffer, Some(element()));
  assert_eq!(count.load(Ordering::Relaxed), 1);
  replace_pending(&buffer, None);
  assert_eq!(count.load(Ordering::Relaxed), 2);
  drop(buffer);
  assert!(weak.upgrade().is_none());
}
