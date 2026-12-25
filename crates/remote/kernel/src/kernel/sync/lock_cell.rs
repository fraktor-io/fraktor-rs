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

//! A value behind a lock of the port.

use alloc::boxed::Box;
use core::cell::UnsafeCell;

use fraktor_actor_port::sync::RawLock;

/// A value that is reached only inside a closed section of its lock.
///
/// A section runs no code of a caller and frees nothing: it moves values out and leaves the rest to the
/// code after it.
pub(crate) struct LockCell<T> {
  lock: Box<dyn RawLock>,
  value: UnsafeCell<T>,
}

// SAFETY: every access to `value` runs in a section of `lock`, and `RawLock` runs one section at a
// time. The value is handed from one thread to the next, so `T: Send` is enough.
unsafe impl<T: Send> Sync for LockCell<T> {}

impl<T> LockCell<T> {
  pub(crate) fn new(lock: Box<dyn RawLock>, value: T) -> Self {
    Self { lock, value: UnsafeCell::new(value) }
  }

  /// Runs `section` on the value and returns its result. `section` must not use this cell again.
  pub(crate) fn with<R>(&self, section: impl FnOnce(&mut T) -> R) -> R {
    let mut section = Some(section);
    let mut result = None;
    self.lock.lock(&mut || {
      let section = section.take().expect("RawLock::lock runs the section only once");
      // SAFETY: the lock is held, so no other section runs, and the reference ends with this one.
      result = Some(section(unsafe { &mut *self.value.get() }));
    });
    result.expect("RawLock::lock runs the section")
  }
}
