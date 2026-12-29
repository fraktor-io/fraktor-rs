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

//! A reference that is replaced as a whole (`DefaultFailureDetectorRegistry.scala:29`,
//! `PhiAccrualFailureDetector.scala:134`).

use alloc::boxed::Box;
use core::{mem, ptr};

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::{Arc, LockCell};

/// The `AtomicReference` that Pekko keeps an immutable value in.
///
/// The lock is held only to copy or swap the pointer. No code of `T` runs under it, not even its `Drop`.
pub(super) struct AtomicReference<T> {
  current: Box<LockCell<Arc<T>>>,
}

impl<T> AtomicReference<T> {
  pub(super) fn new(value: T) -> Self {
    Self { current: Box::new(LockCell::new(SpinLockFactory.new_lock(), Arc::new(value))) }
  }

  /// A number that no other reference has while this one lives, and that moving it does not change.
  pub(super) fn identity(&self) -> usize {
    ptr::from_ref(&*self.current).addr()
  }

  pub(super) fn get(&self) -> Arc<T> {
    self.current.with(|current| Arc::clone(current))
  }

  /// Replaces the value with `new`, whatever it is, and returns the old one.
  #[must_use = "the caller decides where the old value is dropped"]
  pub(super) fn get_and_set(&self, new: T) -> Arc<T> {
    let new = Arc::new(new);
    self.current.with(|current| mem::replace(current, new))
  }

  /// Replaces the value with `new` if it is still `expected`, and returns whether it was.
  pub(super) fn compare_and_set(&self, expected: &Arc<T>, new: T) -> bool {
    let mut other = Arc::new(new);
    // The value that is not kept leaves the section in `other`.
    self.current.with(|current| {
      let unchanged = Arc::ptr_eq(current, expected);
      if unchanged {
        mem::swap(current, &mut other);
      }
      unchanged
    })
  }
}
