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

//! A `ChildFailed` whose cause is an error with a cause of its own, and the drops of both panic
//! (#3995). A second panic while the first one unwinds would abort the process. So every case
//! runs in a child process of this binary, whose end is part of the check.
//!
//! Pekko leaves the exceptions of a `ChildFailed` to the garbage collector, which fails nobody.

use std::env;
use std::error::Error;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::process::Command;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behaviors, ChildFailed, Signal},
  context::ActorContext,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const IN_CHILD: &str = "FRAKTOR_CHILD_FAILED_DROP_CHILD";

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// An error of the user. Its drop tells its name and panics.
#[derive(Debug)]
struct Frail(&'static str, mpsc::Sender<&'static str>);

impl fmt::Display for Frail {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for Frail {}

impl Drop for Frail {
  fn drop(&mut self) {
    // Nobody listens any more once the test has ended.
    self.1.send(self.0).unwrap_or_default();
    panic!("the drop of {} panics (expected)", self.0);
  }
}

fn error_with_a_cause(dropped: &mpsc::Sender<&'static str>) -> ActorError {
  let [outer, inner] = ["outer", "inner"].map(|name| ActorError::custom(Frail(name, dropped.clone())));
  outer.with_cause(inner)
}

/// Waits for both drops, and returns the names in the order of the drops.
fn two_drops(dropped: &mpsc::Receiver<&'static str>) -> [&'static str; 2] {
  [(); 2].map(|()| dropped.recv_timeout(dilated(Duration::from_secs(10))).expect("an error goes"))
}

/// Starts a system whose guardian hands each `ChildFailed` of its failing child to `keep`.
fn with_a_failing_child(
  name: &str,
  dropped: &mpsc::Sender<&'static str>,
  keep: impl Fn(&ChildFailed) + Send + Sync + Clone + 'static,
) -> ActorSystem<()> {
  let dropped = dropped.clone();
  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let dropped = dropped.clone();
    let failing = Behaviors::try_receive(move |_ctx: &mut dyn ActorContext<()>, ()| Err(error_with_a_cause(&dropped)));
    let child = ctx.spawn(failing, "child");
    ctx.watch(&child);
    child.tell(());
    let keep = keep.clone();
    Behaviors::receive_signal(move |_ctx: &mut dyn ActorContext<()>, signal| match signal {
      | Signal::ChildFailed(failed) => {
        keep(failed);
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    })
  });
  ActorSystem::create(guardian, name).expect("the system starts")
}

/// The logger may hold the error longer than the parent, so the last holder is a matter of chance.
#[test]
fn a_signal_that_the_parent_only_reads() {
  in_a_child_process("a_signal_that_the_parent_only_reads", || {
    let (sender, dropped) = mpsc::channel();
    let (told, seen) = mpsc::channel();
    let mut system = with_a_failing_child("child-failed-read", &sender, move |_failed| {
      told.send(()).expect("the test listens");
    });
    seen.recv_timeout(dilated(Duration::from_secs(10))).expect("the parent gets its signal");
    assert_eq!(two_drops(&dropped), ["outer", "inner"]);
    // The thread that drops the errors is still at it, so the process may only end after it.
    system.close().expect("the system ends within its limit");
  });
}

/// The test drops the copy in the place of a behavior that has kept it.
#[test]
fn a_signal_that_outlives_its_delivery() {
  in_a_child_process("a_signal_that_outlives_its_delivery", || {
    let (sender, dropped) = mpsc::channel();
    let (keep, kept) = mpsc::channel();
    let mut system = with_a_failing_child("child-failed-kept", &sender, move |failed| {
      keep.send(failed.clone()).expect("the test listens");
    });
    let failed = kept.recv_timeout(dilated(Duration::from_secs(10))).expect("the parent gets its signal");
    // The kernel and the logger let go of the error meanwhile, which nobody can observe.
    thread::sleep(dilated(Duration::from_millis(300)));
    assert_eq!(dropped.try_recv().ok(), None, "the copy keeps both errors");
    // One panic may come out. A second one would have ended the process.
    drop(catch_unwind(AssertUnwindSafe(|| drop(failed))));
    assert_eq!(two_drops(&dropped), ["outer", "inner"]);
    system.close().expect("the system ends within its limit");
  });
}

#[test]
fn a_signal_that_no_actor_has_got() {
  in_a_child_process("a_signal_that_no_actor_has_got", || {
    let (sender, dropped) = mpsc::channel();
    let system = ActorSystem::create(Behaviors::empty::<()>(), "child-failed-value").expect("the system starts");
    let failed = ChildFailed::new(system.guardian(), FailureCause::from_actor_error(error_with_a_cause(&sender)));
    drop(catch_unwind(AssertUnwindSafe(|| drop(failed))));
    assert_eq!(two_drops(&dropped), ["outer", "inner"]);
  });
}
