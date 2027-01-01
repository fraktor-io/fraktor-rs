// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Contract tests for `ActorContext::spawn_message_adapter`,
//! `message_adapter`, and `ask` in `BehaviorTestKit` (#1334).

use std::{
  error::Error,
  fmt,
  panic::{self, AssertUnwindSafe},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  pattern::{ErrorMessage, StatusReply},
  routing::TimeoutError,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{AskInitiated, Effect},
  BehaviorTestKit, TestInbox,
};

#[derive(Clone, Debug, PartialEq)]
struct Ping(ActorRef<String>);

#[test]
fn ask_rejects_zero_timeout() {
  let target = TestInbox::<Ping>::new();
  let target_ref = target.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, (): ()| {
    context.ask(&target_ref, Duration::ZERO, Ping, |res: Result<String, Arc<dyn Error + Send + Sync>>| match res {
      | Ok(_) | Err(_) => (),
    });
    Behaviors::same()
  }));

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.run(());
  }));
  assert!(outcome.is_err());
  assert!(!target.has_messages());
}

#[test]
fn expected_ask_initiated_rejects_completion_and_timeout() {
  let target = TestInbox::<Ping>::new();
  let expected = AskInitiated::<String>::expected::<Ping, String>(target.actor_ref(), Duration::from_secs(1));
  let mut testkit = BehaviorTestKit::new(Behaviors::ignore::<String>());

  assert!(panic::catch_unwind(AssertUnwindSafe(|| expected.respond_with(&mut testkit, "ok".to_owned()))).is_err());
  assert!(panic::catch_unwind(AssertUnwindSafe(|| expected.timeout(&mut testkit))).is_err());
}

#[test]
fn message_adapter_replaces_previous_registration_for_same_type() {
  let reply_to = TestInbox::<ActorRef<u32>>::new();
  let reply_ref = reply_to.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, msg: String| {
    if msg == "register1" {
      let adapter = context.message_adapter(|n: u32| format!("first:{n}"));
      reply_ref.tell(adapter);
    } else if msg == "register2" {
      let adapter = context.message_adapter(|n: u32| format!("second:{n}"));
      reply_ref.tell(adapter);
    } else {
      context.log().info(&msg);
    }
    Behaviors::same()
  }));

  testkit.run("register1".to_owned());
  let adapter1 = reply_to.receive_message();
  testkit.run("register2".to_owned());
  let adapter2 = reply_to.receive_message();
  assert_eq!(adapter1, adapter2);

  adapter1.tell(7);
  testkit.run_one();
  assert_eq!(testkit.log_entries().len(), 1);
  assert_eq!(testkit.log_entries()[0].message(), "second:7");
}

#[test]
fn spawn_message_adapter_delivers_adapted_message_to_self_inbox() {
  let reply_to = TestInbox::<ActorRef<u32>>::new();
  let reply_ref = reply_to.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, msg: String| {
    if msg == "spawn" {
      let adapter = context.spawn_message_adapter_named(|n: u32| format!("adapted:{n}"), "num");
      reply_ref.tell(adapter);
    } else {
      context.log().info(&msg);
    }
    Behaviors::same()
  }));

  testkit.run("spawn".to_owned());
  let adapter = reply_to.receive_message();
  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAdapter(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  assert_eq!(effect.name(), "num");
  assert!(effect.adapter_ref().is_some());

  adapter.tell(42);
  assert!(testkit.self_inbox().has_messages());
  testkit.run_one();
  assert_eq!(testkit.log_entries().len(), 1);
  assert_eq!(testkit.log_entries()[0].message(), "adapted:42");
}

fn panic_text(action: impl FnOnce()) -> String {
  let panic = panic::catch_unwind(AssertUnwindSafe(action)).expect_err("the call fails");
  let text = panic.downcast_ref::<String>().cloned();
  text.or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned())).expect("the panic has a text")
}

/// A kit whose behavior has adapters for `u32` and `u8`, and the reference of the former. `start` makes it.
fn adapting(start: fn(&mut dyn ActorContext<String>) -> ActorRef<u32>) -> (BehaviorTestKit<String>, ActorRef<u32>) {
  let made = TestInbox::<ActorRef<u32>>::new();
  let told = made.actor_ref().clone();
  let kit = BehaviorTestKit::new(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    told.tell(start(context));
    Behaviors::receive(|context, message: String| {
      context.log().info(&message);
      Behaviors::same()
    })
  }));
  (kit, made.receive_message())
}

/// The reference of the registered adapters puts a message of any type into the inbox of the actor. The actor
/// looks for the adapter as it takes the message (`BehaviorTestKitImpl.scala:219-230`, #4062).
#[test]
fn a_registered_adapter_takes_any_message_and_the_behavior_looks_for_its_adapter() {
  let (mut testkit, adapter) = adapting(|context| {
    context.message_adapter(|number: u8| format!("u8:{number}"));
    context.message_adapter(|number: u32| format!("u32:{number}"))
  });

  adapter.unsafe_upcast::<u32>().tell(1);
  adapter.unsafe_upcast::<u8>().tell(2);
  adapter.to_nothing().unsafe_upcast::<u8>().tell(3);
  adapter.unsafe_upcast::<&'static str>().tell("nobody takes a text");
  adapter.tell(4);

  (0..3).for_each(|_| testkit.run_one());
  let failure = panic_text(|| testkit.run_one());
  assert!(failure.starts_with("can't find a message adaptor for "), "{failure}");
  testkit.run_one();
  assert!(!testkit.self_inbox().has_messages());
  let logged: Vec<String> = testkit.log_entries().iter().map(|entry| entry.message().to_owned()).collect();
  assert_eq!(logged, ["u32:1", "u8:2", "u8:3", "u32:4"]);
}

/// The function of a spawned adapter runs as the test sends, so a message of another type fails there, as the
/// cast of `f(message)` does (`StubbedActorContext.scala:175-189`, #4062).
#[test]
fn a_spawned_adapter_takes_its_messages_through_an_upcast_reference() {
  let (mut testkit, adapter) = adapting(|context| context.spawn_message_adapter(|number: u32| format!("u32:{number}")));

  adapter.unsafe_upcast::<u32>().tell(1);
  testkit.run_one();
  assert_eq!(testkit.log_entries()[0].message(), "u32:1");

  let failure = panic_text(|| adapter.unsafe_upcast::<u8>().tell(2));
  assert!(failure.starts_with("message adapter received unexpected type"), "{failure}");
  assert!(!testkit.self_inbox().has_messages());
}

/// The reference that a recorded ask carries ignores every message (`EffectfulActorContext.scala:80`, #4062).
#[test]
fn the_reply_reference_of_a_recorded_ask_ignores_messages_of_any_type() {
  let target = TestInbox::<Ping>::new();
  let asked = target.actor_ref().clone();
  let _testkit = BehaviorTestKit::new(Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    context.ask(&asked, Duration::from_secs(1), Ping, |_| ());
    Behaviors::empty()
  }));
  let Ping(reply_to) = target.receive_message();
  reply_to.tell("a reply".to_owned());
  reply_to.unsafe_upcast::<u8>().tell(1);
}

/// Adapters a child makes while it starts (in `setup`) send to the child's own
/// inbox, which its test kit reads after the start: Pekko's adapters send to the
/// context's `self` (`ActorContextImpl.scala:316-333`).
#[test]
fn adapters_a_child_makes_while_it_starts_reach_the_childs_inbox() {
  let reply_to = TestInbox::<(ActorRef<u32>, ActorRef<u8>)>::new();
  let reply_ref = reply_to.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, _msg: String| {
    let reply_ref = reply_ref.clone();
    context.spawn(
      Behaviors::setup(move |context| {
        let spawned = context.spawn_message_adapter(|n: u32| format!("spawned:{n}"));
        let registered = context.message_adapter(|n: u8| format!("registered:{n}"));
        reply_ref.tell((spawned, registered));
        Behaviors::receive(|context, msg: String| {
          context.log().info(&msg);
          Behaviors::same()
        })
      }),
      "child",
    );
    Behaviors::same()
  }));

  testkit.run("spawn".to_owned());
  let child = testkit.child_inbox_named::<String>("child").actor_ref().clone();
  let (spawned, registered) = reply_to.receive_message();
  spawned.tell(1);
  registered.tell(2);

  let child_kit = testkit.child_test_kit(&child);
  child_kit.run_one();
  child_kit.run_one();
  let logged: Vec<String> = child_kit.log_entries().iter().map(|entry| entry.message().to_owned()).collect();
  assert_eq!(logged, ["spawned:1", "registered:2"]);
}

#[derive(Clone, Debug, PartialEq)]
struct StatusPing(ActorRef<StatusReply<String>>);

#[derive(Debug, PartialEq, Eq)]
struct CustomAskError(&'static str);

impl fmt::Display for CustomAskError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for CustomAskError {}

#[test]
fn ask_with_status_records_ask_initiated_and_unwraps_outcomes() {
  let target = TestInbox::<StatusPing>::new();
  let target_ref = target.actor_ref().clone();
  let timeout = Duration::from_secs(5);
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, msg: String| {
    if msg == "ask" {
      context.ask_with_status(&target_ref, timeout, StatusPing, |res: Result<String, Arc<dyn Error + Send + Sync>>| {
        match res {
          | Ok(value) => format!("ok:{value}"),
          | Err(err) if err.downcast_ref::<ErrorMessage>().is_some() => format!("err-msg:{err}"),
          | Err(err) if err.downcast_ref::<CustomAskError>().is_some() => format!("err-custom:{err}"),
          | Err(err) if err.downcast_ref::<TimeoutError>().is_some() => format!("err-timeout:{err}"),
          | Err(err) => format!("err-other:{err}"),
        }
      });
    } else {
      context.log().info(&msg);
    }
    Behaviors::same()
  }));

  testkit.run("ask".to_owned());
  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });
  assert_eq!(effect, AskInitiated::<String>::expected::<StatusPing, StatusReply<String>>(target.actor_ref(), timeout));
  assert_eq!(target.receive_message(), effect.ask_message_cloned::<StatusPing>().expect("captured StatusPing"));

  assert_eq!(effect.adapt_response(StatusReply::success("pong".to_owned())), "ok:pong");
  assert_eq!(effect.adapt_response(StatusReply::<String>::error_message("boho")), "err-msg:boho");
  assert_eq!(effect.adapt_response(StatusReply::<String>::error(CustomAskError("boom"))), "err-custom:boom");
  assert!(effect.adapt_timeout().starts_with("err-timeout:Ask timed out on ["));

  effect.respond_with(&mut testkit, StatusReply::success("done".to_owned()));
  assert_eq!(testkit.log_entries().len(), 1);
  assert_eq!(testkit.log_entries()[0].message(), "ok:done");
}

#[test]
fn ask_with_status_timeout_runs_adapted_timeout_error() {
  let target = TestInbox::<StatusPing>::new();
  let target_ref = target.actor_ref().clone();
  let response_timeout = Duration::from_secs(2);
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, msg: String| {
    if msg == "ask" {
      context.ask_with_status(&target_ref, response_timeout, StatusPing, |res| match res {
        | Ok(value) => format!("ok:{value}"),
        | Err(err) if err.downcast_ref::<TimeoutError>().is_some() => format!("timed-out:{err}"),
        | Err(err) => format!("other:{err}"),
      });
    } else {
      context.log().info(&msg);
    }
    Behaviors::same()
  }));

  testkit.run("ask".to_owned());
  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });
  effect.timeout(&mut testkit);
  assert_eq!(testkit.log_entries().len(), 1);
  assert!(testkit.log_entries()[0].message().starts_with("timed-out:Ask timed out on ["));
}

#[test]
fn ask_with_status_rejects_zero_timeout() {
  let target = TestInbox::<StatusPing>::new();
  let target_ref = target.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, (): ()| {
    context.ask_with_status(&target_ref, Duration::ZERO, StatusPing, |_| ());
    Behaviors::same()
  }));

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.run(());
  }));
  assert!(outcome.is_err());
  assert!(!target.has_messages());
}
