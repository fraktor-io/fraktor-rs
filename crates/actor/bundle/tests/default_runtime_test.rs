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

//! A classic application that links `fraktor-actor` and chooses no runtime.
//!
//! The link line is the one of the guides. A name from another crate that uses
//! `fraktor-actor` would hide that this line is enough.

use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Sender};
use std::thread;
use std::time::Duration;

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::runtime_setup::DEFAULT_RUNTIMES;

fn limit() -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  Duration::from_secs(20).mul_f64(factor.unwrap_or(1.0))
}

/// Answers with the name of its thread.
struct Answers(Sender<String>);

impl Actor for Answers {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.send(thread::current().name().unwrap_or_default().to_string()).expect("the test listens");
    Ok(())
  }
}

#[test]
fn create_runs_the_system_on_the_only_default() {
  assert_eq!(DEFAULT_RUNTIMES.len(), 1);
  let mut system = ActorSystem::create("ClassicDefault").expect("the system starts");
  let (answer, answers) = channel();
  system.actor_of(Props::new(move || Answers(answer.clone()))).tell((), system.dead_letters());

  let thread = answers.recv_timeout(limit()).expect("the actor runs, though nobody drives it");
  assert!(thread.starts_with("ClassicDefault-pekko.actor.default-dispatcher-"), "{thread}");
  let refusal = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect_err("the system refuses its caller");
  let refusal = *refusal.downcast::<String>().expect("a text");
  assert!(refusal.contains("the actor system ClassicDefault runs on the threads of its runtime"), "{refusal}");
  system.terminate().try_await_result(limit()).expect("the system ends");
}

#[test]
fn create_refuses_an_invalid_name() {
  let error = ActorSystem::create("not a name").expect_err("the name is refused");
  assert!(error.to_string().contains("invalid ActorSystem name"), "{error}");
}
