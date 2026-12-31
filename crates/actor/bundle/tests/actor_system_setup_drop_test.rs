// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Setups of the user that panic as an `ActorSystemSetup` lets go of them (#4018). A second panic
//! while the first one unwinds would abort the process. So every case runs in a child process of
//! this binary, whose end is part of the check.
//!
//! Pekko keeps the setups in an immutable `Map` and leaves them to the garbage collector
//! (`actor/setup/ActorSystemSetup.scala:64-86`). So neither the end of a set nor a new setup in the
//! place of another can fail there.

use std::env;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::process::Command;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::runtime_setup::RuntimeSource;

mod support {
  mod panicking_setup;

  pub(super) use panicking_setup::{Drops, PanickingSetup};
}

use support::{Drops, PanickingSetup};

const IN_CHILD: &str = "FRAKTOR_SETUP_DROP_CHILD";

type First = PanickingSetup<1, false>;
type Second = PanickingSetup<2, false>;
type OneRuntime = PanickingSetup<3, true>;
type OtherRuntime = PanickingSetup<4, true>;

/// The panic of the user, which a drop must not hide.
#[derive(Debug, PartialEq)]
struct OwnPanic;

/// A setup that panics as the set asks it for a runtime, and again as it is dropped.
#[derive(Debug)]
struct FailingSource {
  _dropped: PanickingSetup<5, false>,
}

impl Setup for FailingSource {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    panic_any(OwnPanic)
  }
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

/// A set of two setups of different types, with the numbers 1 and 2.
fn two_setups(drops: &Drops) -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(First::new(1, drops)).with_setup(Second::new(2, drops))
}

/// Checks that each of `numbers` was dropped once, and nothing else.
#[track_caller]
fn assert_dropped(drops: &Drops, numbers: &[usize]) {
  let mut seen = drops.seen();
  seen.sort_unstable();
  assert_eq!(seen, numbers, "each of these setups goes once, and no other one");
}

/// Checks that `body` ends with the panic of the user.
#[track_caller]
fn assert_own_panic_goes_on<R>(body: impl FnOnce() -> R) {
  let payload = catch_unwind(AssertUnwindSafe(|| drop(body()))).expect_err("the user has panicked");
  assert_eq!(payload.downcast_ref::<OwnPanic>(), Some(&OwnPanic), "the caller gets the first panic");
}

#[test]
fn a_set_that_nobody_uses() {
  in_a_child_process("a_set_that_nobody_uses", || {
    let drops = Drops::default();
    drop(two_setups(&drops));
    assert_dropped(&drops, &[1, 2]);
  });
}

#[test]
fn a_set_that_goes_behind_a_panic() {
  in_a_child_process("a_set_that_goes_behind_a_panic", || {
    let drops = Drops::default();
    assert_own_panic_goes_on(|| {
      let _set = two_setups(&drops);
      panic_any(OwnPanic);
    });
    assert_dropped(&drops, &[1, 2]);
  });
}

/// Puts the setup with the number 2 in the place of the one with the number 1.
fn replace(replaced: fn(First, First) -> ActorSystemSetup) {
  let drops = Drops::default();
  let set = replaced(First::new(1, &drops), First::new(2, &drops));
  assert_dropped(&drops, &[1]);
  assert_eq!(set.get::<First>().map(|setup| setup.number), Some(2), "the later setup is in the set");
  drop(set);
  assert_dropped(&drops, &[1, 2]);
}

#[test]
fn with_setup_replaces_a_setup_of_the_same_type() {
  in_a_child_process("with_setup_replaces_a_setup_of_the_same_type", || {
    replace(|first, later| ActorSystemSetup::empty().with_setup(first).with_setup(later));
  });
}

#[test]
fn and_replaces_a_setup_of_the_same_type() {
  in_a_child_process("and_replaces_a_setup_of_the_same_type", || {
    replace(|first, later| ActorSystemSetup::from(first).and(later));
  });
}

#[test]
fn a_setup_joins_another_of_the_same_type() {
  in_a_child_process("a_setup_joins_another_of_the_same_type", || replace(Setup::and));
}

#[test]
fn a_set_is_made_from_two_setups_of_the_same_type() {
  in_a_child_process("a_set_is_made_from_two_setups_of_the_same_type", || {
    replace(|first, later| ActorSystemSetup::from_setups([Arc::new(first) as Arc<dyn Setup>, Arc::new(later)]));
  });
}

#[test]
fn a_runtime_replaces_the_one_of_another_type() {
  in_a_child_process("a_runtime_replaces_the_one_of_another_type", || {
    let drops = Drops::default();
    let set = two_setups(&drops).with_setup(OneRuntime::new(3, &drops)).with_setup(OtherRuntime::new(4, &drops));
    assert_dropped(&drops, &[3]);
    assert!(set.get::<OneRuntime>().is_none(), "a set holds one runtime");
    assert_eq!(set.get::<OtherRuntime>().map(|setup| setup.number), Some(4), "the later runtime is in the set");
    drop(set);
    assert_dropped(&drops, &[1, 2, 3, 4]);
  });
}

#[test]
fn a_clone_keeps_the_setup_that_another_one_replaces() {
  in_a_child_process("a_clone_keeps_the_setup_that_another_one_replaces", || {
    let drops = Drops::default();
    let before = two_setups(&drops);
    let after = before.clone().with_setup(First::new(3, &drops));
    assert_dropped(&drops, &[]);
    drop(after);
    assert_dropped(&drops, &[3]);
    drop(before);
    assert_dropped(&drops, &[1, 2, 3]);
  });
}

#[test]
fn a_system_that_its_user_drops() {
  in_a_child_process("a_system_that_its_user_drops", || {
    let drops = Drops::default();
    let system = ActorSystem::with_setup("SetupDrop", Arc::new(ChannelBoundary::new()), two_setups(&drops));
    assert_dropped(&drops, &[]);
    drop(system);
    assert_dropped(&drops, &[1, 2]);
  });
}

#[test]
fn a_system_that_has_terminated() {
  in_a_child_process("a_system_that_has_terminated", || {
    let drops = Drops::default();
    let set = two_setups(&drops).with_setup(OneRuntime::new(3, &drops));
    let mut system = ActorSystem::create_with_setup("SetupDrop", set).expect("the system starts");
    system.terminate();
    system.run_until_idle();
    assert!(system.when_terminated().is_completed(), "the system has ended");
    drop(system);
    assert_dropped(&drops, &[1, 2, 3]);
  });
}

#[test]
fn a_system_that_does_not_start() {
  in_a_child_process("a_system_that_does_not_start", || {
    let drops = Drops::default();
    ActorSystem::try_create_with_setup("not a name", two_setups(&drops)).map(|_| ()).expect_err("the name is refused");
    assert_dropped(&drops, &[1, 2]);
  });
}

#[test]
fn a_setup_that_panics_as_it_joins_others() {
  in_a_child_process("a_setup_that_panics_as_it_joins_others", || {
    let failing = |drops: &Drops| FailingSource { _dropped: PanickingSetup::new(3, drops) };

    let drops = Drops::default();
    assert_own_panic_goes_on(|| two_setups(&drops).with_setup(failing(&drops)));
    assert_dropped(&drops, &[1, 2, 3]);

    let drops = Drops::default();
    assert_own_panic_goes_on(|| failing(&drops).and(First::new(1, &drops)));
    assert_dropped(&drops, &[1, 3]);

    let drops = Drops::default();
    let setups: [Arc<dyn Setup>; 3] =
      [Arc::new(failing(&drops)), Arc::new(First::new(1, &drops)), Arc::new(Second::new(2, &drops))];
    assert_own_panic_goes_on(|| ActorSystemSetup::from_setups(setups));
    assert_dropped(&drops, &[1, 2, 3]);
  });
}
