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

//! Direct calls of a test actor that fail while they hold a value whose drop panics (#4009).
//!
//! Pekko throws the failure and leaves the message and the cause to the garbage collector
//! (`TestActorRef.scala:105-117`).

use std::{
  env,
  fmt::{Display, Formatter, Result as FmtResult},
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::atomic::{AtomicBool, Ordering},
};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_actor_ref::TestActorRef};

const IN_CHILD: &str = "FRAKTOR_TEST_ACTOR_RECEIVE_DROP_CHILD";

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

impl Display for Held {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    write!(formatter, "the actor refuses {}", self.0)
  }
}

/// Fails with the number that it gets as the value of its error.
struct Refusing;

impl Actor for Refusing {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    Err(ActorError::custom(Held(*message.downcast_ref::<u32>().expect("a number"))))
  }
}

#[test]
fn a_failure_keeps_its_message_when_the_drop_of_its_error_panics() {
  in_a_child_process("a_failure_keeps_its_message_when_the_drop_of_its_error_panics", || {
    let mut spec = FraktorSpec::new("TestActorRefReceiveDrop");
    let actor = TestActorRef::new(spec.system_mut(), || Refusing);
    assert_eq!(failure_of(|| actor.receive(7_u32)), "the actor refuses 7");
  });
}

#[test]
fn a_stopped_actor_refuses_a_message_whose_drop_panics() {
  in_a_child_process("a_stopped_actor_refuses_a_message_whose_drop_panics", || {
    let mut spec = FraktorSpec::new("TestActorRefReceiveDrop");
    let actor = TestActorRef::new(spec.system_mut(), || Refusing);
    spec.terminate();
    let message = Held(1);
    let outcome = {
      ARMED.store(true, Ordering::SeqCst);
      let outcome = panic::catch_unwind(AssertUnwindSafe(|| actor.receive(message)));
      ARMED.store(false, Ordering::SeqCst);
      outcome
    };
    let failure = outcome.expect_err("the actor has stopped").downcast::<&str>().expect("a plain message");
    assert_eq!(*failure, "underlying actor is terminated");
  });
}
