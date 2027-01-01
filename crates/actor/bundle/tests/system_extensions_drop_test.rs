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

//! An actor system keeps extensions that panic as they are dropped. Each of them goes once, the adapter
//! goes last, and no panic reaches the owner of the system (#4019). Each test runs in a child process,
//! because a panic that meets another one ends the process.

use std::env;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionStartup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

mod support {
  mod panicking_extension;

  pub(super) use panicking_extension::{DropLog, Gone, PanickingAdapter, PanickingExtensionId};
}

use support::{DropLog, Gone, PanickingAdapter, PanickingExtensionId};

/// Tells a child process that it is one.
const IN_CHILD: &str = "FRAKTOR_SYSTEM_EXTENSIONS_DROP_CHILD";

/// The panic of the owner of a system.
#[derive(Debug, PartialEq)]
struct OwnPanic;

/// Runs `body` in a process of its own, which has to end well. `name` is the name of the test.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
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

/// A system that keeps the extensions 1 to `count`.
fn system_with(count: usize, log: &DropLog) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites());
  let mut system = ActorSystem::with_setup("SystemExtensionsDrop", Arc::new(ChannelBoundary::new()), setup);
  for number in 1..=count {
    assert!(system.register_extension(&PanickingExtensionId::new(number, log)).is_ok());
  }
  system
}

/// Ends `system`, which its owner still has. So the owner is the one that drops the extensions.
fn end(system: &mut ActorSystem) {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  system.terminate_and_run().try_await_result(limit).expect("the system ends");
}

/// Runs `body` as the owner of a system does. No panic of a drop may come back.
fn owner<R>(body: impl FnOnce() -> R) -> R {
  catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|_| panic!("the drop of an extension fails the owner"))
}

/// The extension `number`, which did not find the map of the extensions locked.
fn extension(number: usize) -> Gone {
  Gone::Extension { number, under_lock: false }
}

/// Checks that exactly the extensions `numbers` are gone, each once. The map has an order of its own.
#[track_caller]
fn assert_extensions_gone(gone: &[Gone], numbers: &[usize]) {
  assert_eq!(gone.len(), numbers.len(), "each extension goes once: {gone:?}");
  assert!(numbers.iter().all(|number| gone.contains(&extension(*number))), "{numbers:?} go: {gone:?}");
}

#[test]
fn both_extensions_go_with_their_system() {
  in_a_child_process("both_extensions_go_with_their_system", || {
    let log = DropLog::default();
    let system = system_with(2, &log);
    assert_eq!(log.after(0), []);
    owner(|| drop(system));
    assert_extensions_gone(&log.after(2), &[1, 2]);
  });
}

#[test]
fn both_extensions_go_with_a_terminated_system() {
  in_a_child_process("both_extensions_go_with_a_terminated_system", || {
    let log = DropLog::default();
    let mut system = system_with(2, &log);
    end(&mut system);
    assert_eq!(log.after(0), [], "the system keeps its extensions behind its end");
    owner(|| drop(system));
    assert_extensions_gone(&log.after(2), &[1, 2]);
  });
}

#[test]
fn a_single_extension_does_not_fail_the_owner() {
  in_a_child_process("a_single_extension_does_not_fail_the_owner", || {
    let log = DropLog::default();
    let mut system = system_with(1, &log);
    end(&mut system);
    owner(|| drop(system));
    assert_extensions_gone(&log.after(1), &[1]);
  });
}

#[test]
fn an_owner_that_panics_gets_its_own_panic() {
  in_a_child_process("an_owner_that_panics_gets_its_own_panic", || {
    let log = DropLog::default();
    let system = system_with(2, &log);
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      let _held = system;
      panic_any(OwnPanic);
    }));
    assert_eq!(outcome.expect_err("the owner has panicked").downcast_ref::<OwnPanic>(), Some(&OwnPanic));
    assert_extensions_gone(&log.after(2), &[1, 2]);
  });
}

#[test]
fn the_adapter_goes_behind_both_extensions() {
  in_a_child_process("the_adapter_goes_behind_both_extensions", || {
    let log = DropLog::default();
    let system = system_with(2, &log);
    PanickingAdapter::install(&system, &log);
    owner(|| drop(system));
    let gone = log.after(3);
    let (last, extensions) = gone.split_last().expect("something is gone");
    assert_eq!(last, &Gone::Adapter);
    assert_extensions_gone(extensions, &[1, 2]);
  });
}

#[test]
fn a_refused_extension_does_not_fail_the_caller() {
  in_a_child_process("a_refused_extension_does_not_fail_the_caller", || {
    let log = DropLog::default();
    let mut system = system_with(1, &log);
    let refused = PanickingExtensionId::refused(2, &log);
    let registered = owner(|| system.register_extension(&refused).err());
    assert_eq!(registered, Some(PanickingExtensionId::failure()));
    assert_eq!(log.after(1), [extension(2)], "only the refused extension is gone, and the map was not locked");
    owner(|| drop(system));
    assert_extensions_gone(&log.after(2), &[1, 2]);
  });
}

#[test]
fn a_start_that_fails_drops_both_extensions() {
  in_a_child_process("a_start_that_fails_drops_both_extensions", || {
    let log = DropLog::default();
    let startup = ExtensionStartup::new()
      .extension(PanickingExtensionId::new(1, &log))
      .extension(PanickingExtensionId::new(2, &log))
      .extension(PanickingExtensionId::refused(3, &log));
    let boundary = Arc::new(ChannelBoundary::new());
    let started = owner(|| ActorSystem::with_extensions("SystemExtensionsDrop", boundary, startup).err());
    assert_eq!(started, Some(PanickingExtensionId::failure()));
    assert_extensions_gone(&log.after(3), &[1, 2, 3]);
  });
}
