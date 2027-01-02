// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A call and its completion, when the drop of each panics (#4157).
//!
//! A second panic while the first one unwinds aborts the process. So every case runs in a child
//! process of this binary.

extern crate std;

use alloc::{boxed::Box, format, string::String};
use core::{
  future::Future,
  pin::Pin,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Poll},
};
use std::{env, process::Command};

// Links the execution host.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::{InlineTaskExecutor, TaskExecutor},
    supervision::ActorError,
  },
  sync::Arc,
};

use super::complete_on;

const IN_CHILD: &str = "FRAKTOR_JOURNAL_CALL_CHILD";

/// How many values have been dropped in this process, which runs one case.
static DROPPED: AtomicUsize = AtomicUsize::new(0);

fn dropped() -> usize {
  DROPPED.load(Ordering::Relaxed)
}

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("journal::call::tests::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A value of the user. Its drop counts and panics.
struct Held;

/// Captures the value in the closure that calls this.
const fn keep(_: &Held) {}

impl Drop for Held {
  fn drop(&mut self) {
    DROPPED.fetch_add(1, Ordering::Relaxed);
    panic!("the drop of a value panics (expected)");
  }
}

/// A call that keeps its value until it goes itself.
struct Call {
  ends: bool,
  _held: Held,
}

impl Future for Call {
  type Output = Result<(), ActorError>;

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
    if self.ends {
      Poll::Ready(Ok(()))
    } else {
      Poll::Pending
    }
  }
}

fn inline() -> Arc<dyn TaskExecutor> {
  Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>)
}

/// Nothing can wake the call any more, so it goes together with its completion.
#[test]
fn a_call_that_never_ends() {
  in_a_child_process("a_call_that_never_ends", || {
    let completion = Held;
    complete_on(inline(), Call { ends: false, _held: Held }, move |_| keep(&completion));
    assert_eq!(dropped(), 2, "the call and its completion go once each");
  });
}

/// The failure of the completion drops the call.
#[test]
fn a_completion_that_fails() {
  in_a_child_process("a_completion_that_fails", || {
    complete_on(inline(), Call { ends: true, _held: Held }, |_| panic!("the completion fails (expected)"));
    assert_eq!(dropped(), 1, "the call goes once");
  });
}
