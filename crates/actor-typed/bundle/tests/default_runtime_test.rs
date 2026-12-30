// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A typed application that links `fraktor-actor-typed` and chooses no runtime.
//!
//! The link line is the one of the guides, so `fraktor-actor`, which registers the
//! default, comes only through that crate. A name from `fraktor-actor`, or from another
//! crate that uses it, would hide that this line is enough.

use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::channel;
use std::thread;
use std::time::Duration;

use fraktor_actor_kernel::kernel::runtime_setup::DEFAULT_RUNTIMES;
use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::behavior::Behaviors;

fn limit() -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  Duration::from_secs(20).mul_f64(factor.unwrap_or(1.0))
}

#[test]
fn create_runs_the_guardian_on_the_only_default() {
  assert_eq!(DEFAULT_RUNTIMES.len(), 1);
  let (answer, answers) = channel();
  let guardian = Behaviors::receive_message(move |()| {
    answer.send(thread::current().name().unwrap_or_default().to_string()).expect("the test listens");
    Behaviors::same()
  });
  let mut system = ActorSystem::create(guardian, "TypedDefault").expect("the system starts");
  system.tell(());

  let thread = answers.recv_timeout(limit()).expect("the guardian runs, though nobody drives it");
  assert!(thread.starts_with("TypedDefault-pekko.actor.default-dispatcher-"), "{thread}");
  let refusal = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect_err("the system refuses its caller");
  let refusal = *refusal.downcast::<String>().expect("a text");
  assert!(refusal.contains("the actor system TypedDefault runs on the threads of its runtime"), "{refusal}");
  system.terminate().try_await_result(limit()).expect("the system ends");
}

#[test]
fn create_refuses_an_invalid_name_and_a_stopped_guardian() {
  let error = ActorSystem::create(Behaviors::ignore::<()>(), "not a name").err().expect("the name is refused");
  assert!(error.to_string().contains("invalid ActorSystem name"), "{error}");
  let error = ActorSystem::<()>::create(Behaviors::stopped(), "TypedStopped").err().expect("the guardian is refused");
  assert_eq!(error.cause_name(), "InvalidGuardianBehavior", "{error}");
}
