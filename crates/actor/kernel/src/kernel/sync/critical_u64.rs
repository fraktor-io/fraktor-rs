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

//! A 64-bit value for targets without 64-bit atomics.
//!
//! The value lives in a [`Cell`] that only code inside a critical section
//! touches, so an interrupt that the section holds off cannot see or change it
//! halfway through an update. The final binary provides the section, through
//! the `critical-section` crate: this module only enters and leaves it.

use core::cell::Cell;
use core::fmt::{Debug, Formatter, Result as FmtResult};

use core::sync::atomic::Ordering;

/// A 64-bit value that several contexts update, with the calls of an atomic.
///
/// It stands in for `portable_atomic::AtomicU64`, which on these targets takes
/// a spin lock that nobody can choose and that an interrupt can wait on for
/// ever (#2535). No call runs other code inside the section. The section
/// orders every call after the one before it, so the orderings the callers
/// give ask for less than they get.
pub(crate) struct CriticalU64 {
  value: critical_section::Mutex<Cell<u64>>,
}

impl CriticalU64 {
  /// Creates the value `initial`.
  pub(crate) const fn new(initial: u64) -> Self {
    Self { value: critical_section::Mutex::new(Cell::new(initial)) }
  }

  /// Returns the value.
  pub(crate) fn load(&self, _order: Ordering) -> u64 {
    critical_section::with(|token| self.value.borrow(token).get())
  }

  /// Adds `step`, wrapping around at the width, and returns the value from
  /// before.
  pub(crate) fn fetch_add(&self, step: u64, _order: Ordering) -> u64 {
    critical_section::with(|token| {
      let value = self.value.borrow(token);
      value.replace(value.get().wrapping_add(step))
    })
  }
}

impl Debug for CriticalU64 {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    self.load(Ordering::Relaxed).fmt(formatter)
  }
}
