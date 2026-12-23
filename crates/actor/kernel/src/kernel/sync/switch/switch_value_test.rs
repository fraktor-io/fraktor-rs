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

//! Unit tests for the crate-private pieces of the switch (outside the
//! original SwitchSpec): the revert guard reverts on drop and keeps the
//! change once defused, and the monitor takes its lock from a factory.

use alloc::boxed::Box;
use core::panic::{RefUnwindSafe, UnwindSafe};

use fraktor_actor_port::sync::{LockFactory, RawLock};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

mod switch_mbt_test;

use super::super::revert_guard::RevertGuard;
use super::Switch;
use crate::kernel::sync::SpinLockFactory;

#[test]
fn revert_guard_reverts_on_drop() {
  let on = AtomicBool::new(true);
  {
    let _guard = RevertGuard::new(&on, false);
  }
  assert!(!on.load(Ordering::SeqCst), "the guard reverted the flipped state back to `from`");
}

#[test]
fn revert_guard_keeps_the_change_once_defused() {
  let on = AtomicBool::new(true);
  {
    let mut guard = RevertGuard::new(&on, false);
    guard.defuse();
  }
  assert!(on.load(Ordering::SeqCst), "a defused guard leaves the state alone");
}

/// A factory that counts the locks it makes.
#[derive(Default)]
struct CountingLocks {
  made: AtomicUsize,
}

impl LockFactory for CountingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    self.made.fetch_add(1, Ordering::Relaxed);
    SpinLockFactory.new_lock()
  }
}

#[test]
fn a_switch_takes_its_lock_from_the_factory_it_is_given() {
  let locks = CountingLocks::default();
  let switch = Switch::with_lock_factory(true, &locks);
  assert_eq!(locks.made.load(Ordering::Relaxed), 1);
  assert!(switch.is_on(), "the switch starts on, as asked");
  assert!(switch.switch_off());
  assert_eq!(locks.made.load(Ordering::Relaxed), 1, "an operation makes no lock");
}

#[test]
fn a_switch_can_be_shared_with_code_that_catches_a_panic() {
  fn shared<T: Send + Sync + UnwindSafe + RefUnwindSafe>() {}
  shared::<Switch>();
}
