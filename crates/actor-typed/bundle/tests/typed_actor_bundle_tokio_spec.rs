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

//! Typed actors of [`TypedActorBundle`] in a system that a Tokio runtime drives.

use std::{future::Future, time::Duration};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::TypedActorBundle;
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
