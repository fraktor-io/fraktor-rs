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

//! Typed systems on Tokio: those that `TokioRuntimeSetup` starts, and the actors of
//! [`TypedActorBundle::spawn_on_tokio`].

use std::{
  future::Future,
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::TypedActorBundle;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use tokio::{
  runtime::{Builder, Runtime},
  sync::mpsc,
  time::timeout,
};

/// Reports each number, and stops on zero.
fn reporter(reports: mpsc::UnboundedSender<u32>) -> Behavior<u32> {
  Behaviors::receive_message(move |number: u32| {
    if number == 0 {
      return Behaviors::stopped();
    }
    reports.send(number).expect("the test waits for the report");
    Behaviors::same()
  })
}

fn runtimes() -> [Runtime; 2] {
  [Builder::new_current_thread(), Builder::new_multi_thread()]
    .map(|mut builder| builder.worker_threads(2).enable_time().build().expect("build the Tokio runtime"))
}

async fn within_limit<F: Future>(step: &str, future: F) -> F::Output {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  timeout(limit, future).await.unwrap_or_else(|_| panic!("{step} takes longer than {limit:?}"))
}

#[test]
fn a_typed_actor_runs_on_tokio_and_the_system_outlives_it() {
  for runtime in runtimes() {
    let (reports, mut received) = mpsc::unbounded_channel();
    let (running, actor) = TypedActorBundle::spawn_on_tokio(
      runtime.handle(),
      "typed-tokio",
      ActorSystemSetup::empty(),
      reporter(reports),
      "reporter",
    )
    .expect("the system accepts the actor");
    assert_eq!(actor.path().to_string(), "fraktor://typed-tokio/user/reporter");

    runtime.block_on(async {
      actor.tell(7);
      assert_eq!(within_limit("the report", received.recv()).await, Some(7));

      actor.tell(0);
      assert_eq!(within_limit("the stop of the actor", received.recv()).await, None);
      assert!(!running.when_terminated().is_completed(), "the system goes on without the actor");

      within_limit("the shutdown", running.shutdown()).await.expect("the driver joins");
    });
  }
}

#[test]
fn an_invalid_actor_name_is_an_error() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("build the Tokio runtime");
  for name in ["not/a/name", "$reserved", "white space"] {
    let (reports, mut received) = mpsc::unbounded_channel();
    let refused = TypedActorBundle::spawn_on_tokio(
      runtime.handle(),
      "typed-tokio-refused",
      ActorSystemSetup::empty(),
      reporter(reports),
      name,
    );

    let error = refused.err().expect("the system refuses the name");
    assert!(error.to_string().contains(name), "the error names {name:?}: {error}");
    let dropped = runtime.block_on(within_limit("the drop of the behavior", received.recv()));
    assert_eq!(dropped, None, "the refused behavior of {name:?} never runs");
  }
}

/// A runtime that runs only inside `block_on`, and two with one and four threads of their own.
fn runtimes_of_one_and_four() -> [Runtime; 3] {
  let threads = |workers| Builder::new_multi_thread().worker_threads(workers).enable_time().build();
  [Builder::new_current_thread().enable_time().build(), threads(1), threads(4)]
    .map(|runtime| runtime.expect("a runtime"))
}

fn on(runtime: &Runtime) -> TokioRuntimeSetup {
  TokioRuntimeSetup::new(runtime.handle().clone())
}

#[test]
fn a_typed_system_runs_on_the_runtime_of_its_setup() {
  for runtime in runtimes_of_one_and_four() {
    let (reports, mut received) = mpsc::unbounded_channel();
    let system = ActorSystem::create_with_setup(reporter(reports), "typed-setup", on(&runtime)).expect("a system");
    assert_eq!(system.path().to_string(), "fraktor://typed-setup/user");
    let end = system.when_terminated();

    runtime.block_on(async {
      system.tell(7);
      assert_eq!(within_limit("the report", received.recv()).await, Some(7));
      assert!(!end.is_completed(), "the system runs as long as its guardian");

      // `ActorSystem.scala:51-54`: the system ends with its guardian.
      system.tell(0);
      assert_eq!(within_limit("the stop of the guardian", received.recv()).await, None);
      within_limit("the end of the system", end).await;
    });
  }
}

#[test]
fn a_caller_cannot_drive_a_typed_system_on_tokio() {
  for runtime in runtimes_of_one_and_four() {
    let (reports, mut received) = mpsc::unbounded_channel();
    let mut system =
      ActorSystem::create_with_setup(reporter(reports), "typed-undriven", on(&runtime)).expect("a system");

    let refusal =
      catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect_err("the system refuses its caller");
    let refusal = *refusal.downcast::<String>().expect("a text");
    assert!(refusal.contains("typed-undriven") && refusal.contains("ManualRuntimeSetup"), "{refusal}");

    system.tell(7);
    assert_eq!(runtime.block_on(within_limit("the report", received.recv())), Some(7));
    system.close().expect("`close` only waits");
  }
}

#[test]
fn a_typed_system_that_cannot_start_on_tokio_is_an_error() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("build the Tokio runtime");
  let (reports, mut received) = mpsc::unbounded_channel();
  let refused = ActorSystem::create_with_setup(reporter(reports), "not a name", on(&runtime));
  assert!(refused.err().expect("the name is refused").to_string().contains("invalid ActorSystem name"));
  assert_eq!(runtime.block_on(within_limit("the drop of the behavior", received.recv())), None);

  for guardian in [Behaviors::same(), Behaviors::unhandled(), Behaviors::stopped()] {
    let refused = ActorSystem::<u32>::create_with_setup(guardian, "typed-refused", on(&runtime));
    let error = refused.err().expect("a guardian that cannot start creates no system");
    assert_eq!(error.cause_name(), "InvalidGuardianBehavior", "{error}");
  }
}
