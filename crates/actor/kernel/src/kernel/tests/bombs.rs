// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Values of the user that panic as an owner lets go of them (#4089). A second panic while the first
//! one unwinds aborts the process. So every case runs in a child process of this test binary, whose
//! end is part of the check.

use alloc::{format, string::String, sync::Arc};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{
  env,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  process::Command,
};

const IN_CHILD: &str = "FRAKTOR_KERNEL_BOMBS_CHILD";

/// Runs `body` in a child process, which must come to its end by itself. `module` is the
/// `module_path!()` of the test `name`.
pub(crate) fn in_a_child_process(module: &str, name: &str, body: fn(&Bombs)) {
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

/// The panic of an owner, which the values that it holds must not hide.
struct OwnPanic;

/// Makes bombs, and counts the ones that went off.
#[derive(Default)]
pub(crate) struct Bombs(Arc<Fuse>);

#[derive(Default)]
struct Fuse {
  armed: AtomicBool,
  drops: AtomicUsize,
}

impl Bombs {
  pub(crate) fn bomb(&self) -> Bomb {
    Bomb(Arc::clone(&self.0))
  }

  /// Lets `body` drop `count` bombs. None of their panics may leave it.
  #[track_caller]
  pub(crate) fn go_off(&self, count: usize, body: impl FnOnce()) {
    self.0.drops.store(0, Ordering::SeqCst);
    self.0.armed.store(true, Ordering::SeqCst);
    let outcome = catch_unwind(AssertUnwindSafe(body));
    self.0.armed.store(false, Ordering::SeqCst);
    assert!(outcome.is_ok(), "the drop of a value fails the caller");
    assert_eq!(self.0.drops.load(Ordering::SeqCst), count, "every value is dropped once");
  }

  /// Drops what `make` makes, which holds `count` bombs: by itself, and behind a panic of its owner.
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

/// A value of the user whose drop panics once its maker arms it, also while another panic unwinds.
pub(crate) struct Bomb(Arc<Fuse>);

impl Bomb {
  /// Uses the bomb, so that a closure that calls this holds it.
  pub(crate) fn touch(&self) {
    assert!(!self.0.armed.load(Ordering::SeqCst), "nobody calls a value that goes");
  }
}

impl Drop for Bomb {
  fn drop(&mut self) {
    if self.0.armed.load(Ordering::SeqCst) {
      self.0.drops.fetch_add(1, Ordering::SeqCst);
      panic!("the drop of a value panics (expected)");
    }
  }
}
