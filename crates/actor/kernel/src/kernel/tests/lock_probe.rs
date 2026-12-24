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

//! A waker that finds out whether its clone, drop or wake comes under a lock.

use core::task::{RawWaker, RawWakerVTable, Waker};
use std::boxed::Box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Looks at a lock whenever one of its wakers is cloned, dropped or woken, and
/// counts the times the lock was held.
pub(crate) struct LockProbe {
  held: Box<dyn Fn() -> bool + Send + Sync>,
  calls: AtomicUsize,
  under_lock: AtomicUsize,
}

impl LockProbe {
  /// A probe of the lock that `held` finds held or free.
  pub(crate) fn new(held: impl Fn() -> bool + Send + Sync + 'static) -> Arc<Self> {
    Arc::new(Self { held: Box::new(held), calls: AtomicUsize::new(0), under_lock: AtomicUsize::new(0) })
  }

  pub(crate) fn waker(self: &Arc<Self>) -> Waker {
    // SAFETY: the vtable keeps one strong count per waker, taken here.
    unsafe { Waker::from_raw(raw(Arc::into_raw(Arc::clone(self)))) }
  }

  /// How often a waker was cloned, dropped or woken.
  pub(crate) fn calls(&self) -> usize {
    self.calls.load(Ordering::SeqCst)
  }

  /// How many of these calls came while the lock was held.
  pub(crate) fn under_lock(&self) -> usize {
    self.under_lock.load(Ordering::SeqCst)
  }

  fn look(&self) {
    self.calls.fetch_add(1, Ordering::SeqCst);
    if (self.held)() {
      self.under_lock.fetch_add(1, Ordering::SeqCst);
    }
  }
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

fn raw(probe: *const LockProbe) -> RawWaker {
  RawWaker::new(probe.cast(), &VTABLE)
}

unsafe fn clone(data: *const ()) -> RawWaker {
  let probe = data.cast::<LockProbe>();
  // SAFETY: `data` comes from `Arc::into_raw` in `LockProbe::waker`, and each waker
  // holds one strong count of it.
  unsafe {
    (*probe).look();
    Arc::increment_strong_count(probe);
  }
  raw(probe)
}

unsafe fn wake(data: *const ()) {
  // SAFETY: as in `clone`; `wake` consumes the waker's count.
  unsafe {
    wake_by_ref(data);
    drop_waker(data);
  }
}

unsafe fn wake_by_ref(data: *const ()) {
  // SAFETY: as in `clone`.
  unsafe { (*data.cast::<LockProbe>()).look() };
}

unsafe fn drop_waker(data: *const ()) {
  let probe = data.cast::<LockProbe>();
  // SAFETY: as in `clone`; the drop releases the waker's count.
  unsafe {
    (*probe).look();
    Arc::decrement_strong_count(probe);
  }
}
