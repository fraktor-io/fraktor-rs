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

//! A typed probe whose reference is told a message of another type (#4073).
//!
//! Pekko's test actor puts every message into the queue (`TestProbeImpl.scala:54-66`), so the sender goes on
//! and the next expectation fails (`TestProbeImpl.scala:172-183,191-192,219-225,265-275,300-332`).

use std::{
  any::{type_name, Any},
  env,
  fmt::Debug,
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, FishingOutcome};

const IN_CHILD: &str = "FRAKTOR_TEST_PROBE_OTHER_TYPE_CHILD";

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

fn probe_of<M: Send + Debug + 'static>() -> (ActorTestKit, TestProbe<M>) {
  let kit = ActorTestKit::new("TestProbeOtherType");
  let probe = kit.create_test_probe::<M>();
  (kit, probe)
}

fn erased(probe: &TestProbe<u32>) -> ActorRef<Box<dyn Any + Send>> {
  probe.actor_ref().unsafe_upcast()
}

/// Returns the message that `call` fails with.
fn failure_of<R>(call: impl FnOnce() -> R) -> String {
  let Err(failure) = panic::catch_unwind(AssertUnwindSafe(|| drop(call()))) else { panic!("the call fails") };
  *failure.downcast::<String>().expect("the message of an assertion")
}

/// A type of the user that says nothing but its name.
struct Silent;

const TEXT: &str = "a message of type alloc::string::String (\"text\")";

#[test]
fn a_probe_queues_a_message_of_another_type_and_expect_message_names_it() {
  let (_kit, probe) = probe_of::<u32>();
  erased(&probe).tell(Box::new("text".to_owned()));
  assert_eq!(failure_of(|| probe.expect_message(1)), format!("expected 1, found {TEXT}"));
}

#[test]
fn a_silent_type_is_named_by_its_path() {
  let (_kit, probe) = probe_of::<u32>();
  erased(&probe).tell_erased(Silent);
  let failure = failure_of(|| probe.expect_message(1));
  assert_eq!(failure, format!("expected 1, found a message of type {}", type_name::<Silent>()));
}

#[test]
fn a_typed_upcast_reference_names_the_type_as_well() {
  let (_kit, probe) = probe_of::<u32>();
  probe.actor_ref().unsafe_upcast::<Silent>().tell(Silent);
  let failure = failure_of(|| probe.expect_message(1));
  assert_eq!(failure, format!("expected 1, found a message of type {}", type_name::<Silent>()));
}

#[test]
fn expect_no_message_names_the_other_type() {
  let (_kit, probe) = probe_of::<u32>();
  erased(&probe).tell_erased("text".to_owned());
  assert_eq!(failure_of(|| probe.expect_no_message()), format!("Received unexpected message {TEXT}"));
}

#[test]
fn receive_message_names_the_other_type() {
  let (_kit, probe) = probe_of::<u32>();
  for _ in 0..2 {
    erased(&probe).tell_erased("text".to_owned());
  }
  let expected = format!("Received {TEXT} during receiveMessage while waiting for a message of type u32");
  assert_eq!(failure_of(|| probe.receive_message()), expected);
  assert_eq!(failure_of(|| probe.receive_message_within(Duration::from_secs(1))), expected);
}

#[test]
fn receive_messages_names_the_other_type() {
  let (_kit, probe) = probe_of::<u32>();
  probe.actor_ref().tell(1);
  erased(&probe).tell_erased("text".to_owned());
  assert_eq!(failure_of(|| probe.receive_messages(2)), format!("received {TEXT} while expecting 2 messages (got 1)"));
}

#[test]
fn fishing_names_the_other_type_and_does_not_ask_the_fisher() {
  let (_kit, probe) = probe_of::<u32>();
  let expected = format!("Unexpected message {TEXT} while fishing for messages, seen messages [1], hint: the hint");
  let second = Duration::from_secs(1);

  probe.actor_ref().tell(1);
  erased(&probe).tell_erased("text".to_owned());
  assert_eq!(failure_of(|| probe.fish_for_message(second, "the hint", |_| FishingOutcome::Continue)), expected);

  probe.actor_ref().tell(1);
  erased(&probe).tell_erased("text".to_owned());
  let failure = failure_of(|| probe.fish_for_message_pf(second, "the hint", |_| Some(FishingOutcome::Continue)));
  assert_eq!(failure, expected);
}

/// The probe goes on with the message behind the one of another type.
#[test]
fn messages_keep_their_order_around_one_of_another_type() {
  let (_kit, probe) = probe_of::<u32>();
  probe.actor_ref().tell(1);
  erased(&probe).tell_erased("text".to_owned());
  probe.actor_ref().tell(2);
  assert_eq!(probe.expect_message(1), 1);
  assert_eq!(failure_of(|| probe.receive_message()).split(" during").next(), Some(&*format!("Received {TEXT}")));
  assert_eq!(probe.receive_message(), 2);
  probe.expect_no_message();
}

#[test]
fn a_message_of_the_probe_in_a_box_is_no_other_type() {
  let (_kit, probe) = probe_of::<u32>();
  erased(&probe).tell(Box::new(1_u32));
  erased(&probe).tell_erased(2_u32);
  assert_eq!(probe.receive_messages(2), [1, 2]);
}

#[test]
fn a_probe_of_boxes_takes_every_type() {
  let (_kit, probe) = probe_of::<Box<dyn Any + Send>>();
  probe.actor_ref().tell_erased("text".to_owned());
  probe.actor_ref().unsafe_upcast::<u32>().tell(7);
  assert_eq!(probe.receive_message().downcast_ref::<String>().map(String::as_str), Some("text"));
  assert_eq!(probe.receive_message().downcast_ref::<u32>(), Some(&7));
}

/// The envelope of a reference takes another way to the actor of the probe than `tell`.
#[test]
fn an_envelope_with_another_type_reaches_the_queue() {
  let (kit, probe) = probe_of::<u32>();
  let envelope = erased(&probe).envelope(Box::new("text".to_owned())).expect("a probe has an actor of the kernel");
  let actor = probe.actor_ref().classic_ref().expect("a probe has an actor of the kernel");
  actor.tell(envelope, actor.no_sender());
  kit.system().classic().downgrade().run_until_idle();
  assert_eq!(failure_of(|| probe.expect_message(1)), format!("expected 1, found {TEXT}"));
}

/// The actor that sends lives on, so the test sees the message and no timeout.
#[test]
fn an_actor_that_tells_another_type_goes_on() {
  let (kit, probe) = probe_of::<u32>();
  let (target, typed) = (erased(&probe), probe.actor_ref().clone());
  let sender = kit.spawn(Behaviors::receive_message(move |number: u32| {
    if number == 0 {
      target.tell_erased("text".to_owned());
    } else {
      typed.tell(number);
    }
    Behaviors::same()
  }));
  sender.tell(0);
  sender.tell(7);
  assert_eq!(failure_of(|| probe.expect_message(1)), format!("expected 1, found {TEXT}"));
  assert_eq!(probe.expect_message(7), 7);
}

/// Whether the drops of the values panic. They do so only during the call under test.
static ARMED: AtomicBool = AtomicBool::new(false);
static DROPPED: AtomicUsize = AtomicUsize::new(0);

/// A message of another type whose drop panics.
struct Frail;

impl Drop for Frail {
  fn drop(&mut self) {
    if ARMED.load(Ordering::SeqCst) {
      DROPPED.fetch_add(1, Ordering::SeqCst);
      panic!("the drop of a value panics (expected)");
    }
  }
}

/// Lets `call` fail over a [`Frail`] whose drop panics, and compares its message, which names the type.
fn fails_over_a_frail_message<R>(call: impl FnOnce(&TestProbe<u32>) -> R, expected: impl FnOnce(&str) -> String) {
  let (_kit, probe) = probe_of::<u32>();
  erased(&probe).tell_erased(Frail);
  ARMED.store(true, Ordering::SeqCst);
  let failure = failure_of(|| call(&probe));
  ARMED.store(false, Ordering::SeqCst);
  assert_eq!(failure, expected(&format!("a message of type {}", type_name::<Frail>())));
  assert_eq!(DROPPED.load(Ordering::SeqCst), 1, "the message goes once");
}

#[test]
fn expect_message_keeps_its_failure_when_the_drop_panics() {
  in_a_child_process("expect_message_keeps_its_failure_when_the_drop_panics", || {
    fails_over_a_frail_message(|probe| probe.expect_message(1), |frail| format!("expected 1, found {frail}"));
  });
}

#[test]
fn expect_no_message_keeps_its_failure_when_the_drop_panics() {
  in_a_child_process("expect_no_message_keeps_its_failure_when_the_drop_panics", || {
    fails_over_a_frail_message(
      |probe| probe.expect_no_message(),
      |frail| format!("Received unexpected message {frail}"),
    );
  });
}

#[test]
fn receive_message_keeps_its_failure_when_the_drop_panics() {
  in_a_child_process("receive_message_keeps_its_failure_when_the_drop_panics", || {
    fails_over_a_frail_message(
      |probe| probe.receive_message(),
      |frail| format!("Received {frail} during receiveMessage while waiting for a message of type u32"),
    );
  });
}

#[test]
fn receive_messages_keeps_its_failure_when_the_drop_panics() {
  in_a_child_process("receive_messages_keeps_its_failure_when_the_drop_panics", || {
    fails_over_a_frail_message(
      |probe| probe.receive_messages(1),
      |frail| format!("received {frail} while expecting 1 messages (got 0)"),
    );
  });
}

#[test]
fn fishing_keeps_its_failure_when_the_drop_panics() {
  in_a_child_process("fishing_keeps_its_failure_when_the_drop_panics", || {
    fails_over_a_frail_message(
      |probe| probe.fish_for_message(Duration::from_secs(1), "the hint", |_| FishingOutcome::Continue),
      |frail| format!("Unexpected message {frail} while fishing for messages, seen messages [], hint: the hint"),
    );
  });
}

/// Nobody takes the messages, so they go with the probe and its actor.
#[test]
fn messages_of_another_type_that_nobody_takes_go_one_by_one() {
  in_a_child_process("messages_of_another_type_that_nobody_takes_go_one_by_one", || {
    let (kit, probe) = probe_of::<u32>();
    for _ in 0..2 {
      erased(&probe).tell_erased(Frail);
    }
    kit.system().classic().downgrade().run_until_idle();
    ARMED.store(true, Ordering::SeqCst);
    drop(probe);
    drop(kit);
    assert_eq!(DROPPED.load(Ordering::SeqCst), 2, "every message goes once");
  });
}
