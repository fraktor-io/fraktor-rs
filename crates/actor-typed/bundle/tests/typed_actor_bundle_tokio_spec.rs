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

//! Typed actors in the systems that `TokioRuntimeSetup` starts.

use std::{
  future::Future,
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem as ClassicActorSystem;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::adapter::classic::ClassicActorSystemOps;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_actor_typed_kernel::props::Props;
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

async fn within_limit<F: Future>(step: &str, future: F) -> F::Output {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  timeout(limit, future).await.unwrap_or_else(|_| panic!("{step} takes longer than {limit:?}"))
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
fn a_child_of_the_guardian_runs_on_tokio_and_the_system_outlives_it() {
  for runtime in runtimes_of_one_and_four() {
    let (reports, mut received) = mpsc::unbounded_channel();
    let (spawned, mut child) = mpsc::unbounded_channel();
    let (seen, mut stop) = mpsc::unbounded_channel();
    let guardian = Behaviors::setup(move |context| {
      let child = context.spawn(reporter(reports.clone()), "reporter");
      context.watch_with(&child, ());
      spawned.send(child).expect("the test waits for the child");
      let seen = seen.clone();
      Behaviors::receive_message(move |()| {
        seen.send(()).expect("the test waits for the stop");
        Behaviors::same()
      })
    });
    let system = ActorSystem::create_with_setup(guardian, "typed-tokio", on(&runtime)).expect("a system");

    runtime.block_on(async {
      let child = within_limit("the start of the child", child.recv()).await.expect("the guardian starts");
      assert_eq!(child.path().to_string(), "fraktor://typed-tokio/user/reporter");
      child.tell(7);
      assert_eq!(within_limit("the report", received.recv()).await, Some(7));

      child.tell(0);
      assert_eq!(within_limit("the stop of the child", stop.recv()).await, Some(()));
      assert!(!system.when_terminated().is_completed(), "the system goes on without the child");

      within_limit("the end of the system", system.terminate()).await;
    });
  }
}

#[test]
fn a_classic_system_on_tokio_refuses_a_typed_actor_with_an_invalid_name() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("build the Tokio runtime");
  let mut system = ClassicActorSystem::create_with_setup("typed-tokio-refused", on(&runtime)).expect("a system");
  for name in ["not/a/name", "$reserved", "white space"] {
    let (reports, mut received) = mpsc::unbounded_channel();
    let refused = system.spawn(reporter(reports), name, &Props::empty());

    let error = refused.expect_err("the system refuses the name");
    assert!(error.to_string().contains(name), "the error names {name:?}: {error}");
    let dropped = runtime.block_on(within_limit("the drop of the behavior", received.recv()));
    assert_eq!(dropped, None, "the refused behavior of {name:?} never runs");
  }
  runtime.block_on(within_limit("the end of the system", system.terminate()));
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
