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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextPipeToSelfSpec.scala`.
//!
//! The original pipes Scala `Future`s; the port pipes Rust futures whose
//! output is a `Result`, as Pekko's `Try`. `Future.successful` and
//! `Future.failed` are `std::future::ready`, and a `Promise` is the test's
//! own [`Promise`](support::Promise).
//!
//! The original's `pipe-to-self-spec-dispatcher` is a `PinnedDispatcher` of the
//! test kit's config, and the actor is checked to run the function on that
//! dispatcher's thread (`ActorContextPipeToSelfSpec.scala:99`). The port
//! registers the dispatcher as a pinned dispatcher of the test kit's
//! `Dispatchers`, on the executors of the system's `ChannelBoundary`, and
//! spawns the actor under it from a parent, as the port's `ActorTestKit` spawns
//! without props.
//! `the_scala_dsl_actor_context_pipe_to_self_must_run_the_function_in_the_actor`,
//! which is not a case of the original, also checks that the function of a
//! future completed on another thread does not run on that thread.
//!
//! "handle adapted null" (`ActorContextPipeToSelfSpec.scala:48-71`) checks
//! that a function that returns `null` is warned about and its result
//! ignored. The function of `pipe_to_self` returns a `T`, which cannot be
//! null in Rust, so the case is left out with the owner's approval (item
//! 3505). `handle_adapted_none` keeps what the case asks of the function
//! itself: a future whose value is absent (`Ok(None)`) still runs the
//! function, and what it returns, `None` included, reaches the actor as a
//! message.

mod support {
  mod promise;

  pub(super) use promise::Promise;
}

use std::{
  fmt,
  future::{ready, Future},
  thread,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, dispatch::Dispatchers, executor::ShardBoundary};
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  props::Props,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use support::Promise;

const DISPATCHER: &str = "pipe-to-self-spec-dispatcher";
const SYSTEM_NAME: &str = "ActorContextPipeToSelfSpec";

/// `object Fail extends NoStackTrace`.
#[derive(Debug)]
struct Fail;

impl fmt::Display for Fail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Fail")
  }
}

#[derive(Debug)]
struct Msg {
  response: String,
  self_name: String,
  thread_name: String,
}

/// The test kit whose system has the pinned `pipe-to-self-spec-dispatcher`.
fn pinned_test_kit() -> ActorTestKit {
  let executors = ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_pinned(DISPATCHER, executors));
  ActorTestKit::with_setup(SYSTEM_NAME, setup)
}

/// Spawns `behavior` named `name` on the pinned dispatcher.
fn spawn_pinned(kit: &ActorTestKit, behavior: Behavior<Msg>, name: String) {
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    context.spawn_with_props(behavior.clone(), &name, Props::empty().with_dispatcher_from_config(DISPATCHER));
    Behaviors::empty()
  }));
}

/// `responseFrom` (`ActorContextPipeToSelfSpec.scala:77-102`), which pipes
/// the future `future` makes.
fn response_from<F>(future: impl Fn() -> F + Send + Sync + 'static, postfix: &str) -> String
where
  F: Future<Output = Result<String, Fail>> + Send + 'static,
{
  let kit = pinned_test_kit();
  let probe: TestProbe<Msg> = kit.create_test_probe();
  let reply_to = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |context: &mut dyn ActorContext<Msg>| {
    let self_name = context.self_ref().path().name().to_owned();
    context.pipe_to_self(future(), move |result| {
      let response = match result {
        | Ok(s) => format!("ok: {s}"),
        | Err(e) => format!("ko: {e}"),
      };
      Msg { response, self_name, thread_name: thread::current().name().unwrap_or_default().to_owned() }
    });
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |msg| {
      reply_to.tell(msg);
      Behaviors::stopped()
    })
  });
  let name = format!("pipe-to-self-spec-{postfix}");
  spawn_pinned(&kit, behavior, name.clone());

  let msg = probe.receive_message();
  assert_eq!(msg.self_name, name);
  assert!(
    msg.thread_name.starts_with(&format!("{SYSTEM_NAME}-{DISPATCHER}")),
    "the function ran on {:?}, not on the actor's dispatcher",
    msg.thread_name
  );
  msg.response
}

// "The Scala DSL ActorContext pipeToSelf" must "handle success"
// (ActorContextPipeToSelfSpec.scala:46).
#[test]
fn the_scala_dsl_actor_context_pipe_to_self_must_handle_success() {
  assert_eq!(response_from(|| ready(Ok("hi".to_owned())), "success"), "ok: hi");
}

// "The Scala DSL ActorContext pipeToSelf" must "handle failure"
// (ActorContextPipeToSelfSpec.scala:47).
#[test]
fn the_scala_dsl_actor_context_pipe_to_self_must_handle_failure() {
  assert_eq!(response_from(|| ready(Err(Fail)), "failure"), "ko: Fail");
}

// What "handle adapted null" (ActorContextPipeToSelfSpec.scala:48-71) asks of
// the function: it runs for a future whose value is absent, and the absent
// value it returns reaches the actor as a message.
#[test]
fn the_scala_dsl_actor_context_pipe_to_self_must_handle_adapted_none() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let adapting: TestProbe<String> = kit.create_test_probe();
  let probe: TestProbe<Option<String>> = kit.create_test_probe();
  let promise: Promise<Result<Option<String>, Fail>> = Promise::new();
  let adapting_ref = adapting.actor_ref().clone();
  let reply_to = probe.actor_ref().clone();
  let piped = promise.clone();
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<Option<String>>| {
    let adapting_ref = adapting_ref.clone();
    context.pipe_to_self(piped.clone(), move |result| match result {
      | Ok(value) => {
        adapting_ref.tell("adapting".to_owned());
        value
      },
      | Err(fail) => panic!("{fail}"),
    });
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |msg| {
      reply_to.tell(msg);
      Behaviors::same()
    })
  }));

  promise.complete(Ok(None));
  adapting.expect_message("adapting".to_owned());
  probe.expect_message(None);
}

// Not a case of the original: the function of a future completed on another
// thread runs in the actor, not on the thread that completed it, which the
// original checks with the dispatcher's thread name.
#[test]
fn the_scala_dsl_actor_context_pipe_to_self_must_run_the_function_in_the_actor() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe: TestProbe<(Msg, String)> = kit.create_test_probe();
  let piped_probe: TestProbe<&'static str> = kit.create_test_probe();
  let promise: Promise<Result<String, Fail>> = Promise::new();
  let reply_to = probe.actor_ref().clone();
  let piped_ref = piped_probe.actor_ref().clone();
  let piped = promise.clone();
  kit.spawn_named(
    Behaviors::setup(move |context: &mut dyn ActorContext<Msg>| {
      let self_name = context.self_ref().path().name().to_owned();
      context.pipe_to_self(piped.clone(), move |result| Msg {
        response: format!("{result:?}"),
        self_name,
        thread_name: thread::current().name().unwrap_or_default().to_owned(),
      });
      piped_ref.tell("piped");
      let reply_to = reply_to.clone();
      Behaviors::receive_message(move |msg| {
        reply_to.tell((msg, thread::current().name().unwrap_or_default().to_owned()));
        Behaviors::stopped()
      })
    }),
    "pipe-to-self-spec-elsewhere",
  );
  piped_probe.expect_message("piped");

  thread::Builder::new()
    .name("completing-thread".to_owned())
    .spawn(move || promise.complete(Ok("elsewhere".to_owned())))
    .expect("the completing thread starts")
    .join()
    .expect("the completing thread completes the promise");

  let (msg, handling_thread) = probe.receive_message();
  assert_eq!(msg.response, "Ok(\"elsewhere\")");
  assert_ne!(msg.thread_name, "completing-thread", "the function ran where the future completed");
  assert_eq!(msg.thread_name, handling_thread, "the function ran where the actor handles its message");
}
