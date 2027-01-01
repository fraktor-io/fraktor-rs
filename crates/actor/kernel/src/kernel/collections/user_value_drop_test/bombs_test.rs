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

//! Values of the user whose drop panics, and the child process in which a case lets them go (#4089).

use alloc::{format, string::String, sync::Arc};
use core::{
  cmp::Ordering,
  fmt,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering},
};
use std::{
  env,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  process::Command,
};

const IN_CHILD: &str = "FRAKTOR_COLLECTIONS_DROP_CHILD";

/// Runs `body`, which belongs to the test `name` of `module`, in a child process of this binary. It
/// must come to its end by itself.
pub(crate) fn in_a_child_process_of(module: &str, name: &str, body: fn(&Bombs)) {
  if env::var_os(IN_CHILD).is_some() {
    return body(&Bombs::default());
  }
  let (_, module) = module.split_once("::").expect("the module has a crate before it");
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Whether the values that share it panic as they go, and how many have done so.
#[derive(Default)]
struct Fuse {
  armed: AtomicBool,
  drops: AtomicUsize,
}

/// The panic of an owner, which the values that it holds must not hide.
pub(crate) struct OwnPanic;

/// Makes the values of one case.
#[derive(Default)]
pub(crate) struct Bombs(Arc<Fuse>);

impl Bombs {
  pub(crate) fn bomb(&self, number: u8) -> Bomb {
    Bomb { number, fuse: Arc::clone(&self.0) }
  }

  /// Runs `body`, in which every drop of a value panics. No such panic may leave it.
  pub(super) fn armed<R>(&self, body: impl FnOnce() -> R) -> R {
    self.0.armed.store(true, AtomicOrdering::SeqCst);
    let outcome = catch_unwind(AssertUnwindSafe(body));
    self.0.armed.store(false, AtomicOrdering::SeqCst);
    outcome.unwrap_or_else(|_| panic!("the drop of a value fails the caller"))
  }

  /// Lets `body` drop `count` values, all of which panic.
  #[track_caller]
  pub(crate) fn go_off(&self, count: usize, body: impl FnOnce()) {
    self.0.drops.store(0, AtomicOrdering::SeqCst);
    self.armed(body);
    assert_eq!(self.0.drops.load(AtomicOrdering::SeqCst), count, "each of these values goes once");
  }

  /// Drops what `make` makes, which holds `count` values: by itself, and behind a panic of its owner.
  #[track_caller]
  pub(crate) fn go_with<C>(&self, count: usize, make: impl Fn() -> C) {
    let made = make();
    self.go_off(count, || drop(made));
    let made = make();
    self.go_off(count, || {
      let outcome = catch_unwind(AssertUnwindSafe(|| {
        let _made = made;
        panic_any(OwnPanic);
      }));
      assert!(outcome.is_err_and(|payload| payload.is::<OwnPanic>()), "the panic of the owner goes on");
    });
  }
}

/// A value of the user whose drop panics once its fuse is armed, also while another panic unwinds.
#[derive(Clone)]
pub(crate) struct Bomb {
  pub(super) number: u8,
  fuse: Arc<Fuse>,
}

impl Drop for Bomb {
  fn drop(&mut self) {
    if self.fuse.armed.load(AtomicOrdering::SeqCst) {
      self.fuse.drops.fetch_add(1, AtomicOrdering::SeqCst);
      panic!("the drop of value {} panics (expected)", self.number);
    }
  }
}

impl fmt::Debug for Bomb {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", self.number)
  }
}

impl PartialEq for Bomb {
  fn eq(&self, other: &Self) -> bool {
    self.number == other.number
  }
}

impl Eq for Bomb {}

impl PartialOrd for Bomb {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Bomb {
  fn cmp(&self, other: &Self) -> Ordering {
    self.number.cmp(&other.number)
  }
}
