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

//! Unit tests for the test actor that a test kit starts.

use std::env;
use std::panic::{self, AssertUnwindSafe};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;

use super::{spawn_test_actor, TestKitBase};
use crate::test_kit::expected_messages::ClassOf;
use crate::test_kit::TestActorQueue;
use crate::test_kit_extension::TestKitSettings;

mod test_actor_watch_mbt_test;

const IN_CHILD: &str = "FRAKTOR_TEST_KIT_BASE_DROP_CHILD";

/// Whether the drops of the values panic. They do so only during the call under test.
static ARMED: AtomicBool = AtomicBool::new(false);

/// Runs `body` in a child process of this binary, as a second panic during an unwind aborts the process.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let module = module_path!().split_once("::").expect("a module of the test crate").1;
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    // A backtrace for each panic would take most of the time.
    .env("RUST_BACKTRACE", "0")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Runs `call`, in which the drop of each value panics, and returns the message that it fails with.
fn failure_of(call: impl FnOnce()) -> String {
  ARMED.store(true, Ordering::SeqCst);
  let outcome = panic::catch_unwind(AssertUnwindSafe(call));
  ARMED.store(false, Ordering::SeqCst);
  *outcome.expect_err("the call fails").downcast::<String>().expect("the message of an assertion")
}

/// A value of the user.
#[derive(Clone, Debug)]
struct Held(u32);

impl Drop for Held {
  fn drop(&mut self) {
    assert!(!ARMED.load(Ordering::SeqCst), "the drop of a value panics (expected)");
  }
}

impl PartialEq<Held> for Message {
  fn eq(&self, other: &Held) -> bool {
    self.downcast_ref::<Held>().is_some_and(|held| held.0 == other.0)
  }
}

/// A kit whose queue holds the values 1 and 2.
fn kit_with_two_values() -> (ActorSystem, TestKitBase) {
  let mut system = ActorSystem::new("TestKitBaseDrop", Arc::new(ChannelBoundary::new()));
  let base = TestKitBase::new(&system, TestKitSettings::from_system(&system), None);
  let target = base.test_actor();
  target.tell(Held(1), target.no_sender());
  target.tell(Held(2), target.no_sender());
  system.run_until_idle();
  (system, base)
}

/// An assertion that fails while the messages are still those of the kit. Pekko leaves them to the garbage
/// collector (`TestKit.scala:648-690`).
#[test]
fn the_messages_of_expect_msg_all_of_do_not_end_the_process_of_a_failing_assertion() {
  in_a_child_process("the_messages_of_expect_msg_all_of_do_not_end_the_process_of_a_failing_assertion", || {
    let (_system, mut base) = kit_with_two_values();
    let (one, two) = (Held(1), Held(2));
    let failure = failure_of(|| {
      let received = base.expect_msg_all_of(Duration::ZERO, &[&one, &two]);
      panic!("the assertion after {} messages", received.len());
    });
    assert_eq!(failure, "the assertion after 2 messages");
  });
}

#[test]
fn the_values_of_expect_msg_all_class_of_do_not_end_the_process_of_a_failing_assertion() {
  in_a_child_process("the_values_of_expect_msg_all_class_of_do_not_end_the_process_of_a_failing_assertion", || {
    let (_system, mut base) = kit_with_two_values();
    let failure = failure_of(|| {
      let received = base.expect_msg_all_class_of(Duration::ZERO, &[ClassOf::of::<Held>(); 2]);
      panic!("the assertion after {} values", received.len());
    });
    assert_eq!(failure, "the assertion after 2 values");
  });
}

#[test]
fn a_mismatch_keeps_its_message_when_the_drops_of_the_messages_panic() {
  in_a_child_process("a_mismatch_keeps_its_message_when_the_drops_of_the_messages_panic", || {
    let (_system, mut base) = kit_with_two_values();
    let (one, three) = (Held(1), Held(3));
    let failure = failure_of(|| drop(base.expect_msg_all_of(Duration::ZERO, &[&one, &three])));
    assert!(failure.starts_with("not found [Held(3)] found unexpected ["), "{failure}");
  });
}

#[test]
fn a_stopped_test_actor_is_released_once_its_reference_is_dropped() {
  let mut system = ActorSystem::new("TestKitBaseTest", Arc::new(ChannelBoundary::new()));
  let queue = Arc::new(TestActorQueue::new());
  let released = Arc::downgrade(&queue);
  let reference = spawn_test_actor(&system.downgrade(), "released", queue, false);

  system.downgrade().stop(&reference);
  system.run_until_idle();
  drop(reference);

  assert!(released.upgrade().is_none(), "the stopped test actor keeps its queue alive");
}
