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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/GracefulStopDocSpec.scala`
//! (2 cases).
//!
//! `IllustrateWatch` and `IllustrateWatchWith` (L81-135) are samples that no
//! upstream case runs, so they are not ported. The upstream cases sleep for
//! 100 ms while the dispatcher threads start the workers. A fraktor system is
//! driven by its caller, so each port waits for the log messages of the sample
//! instead, which also asserts what the upstream cases only print.

use std::{convert::Infallible, sync::Arc, time::Duration};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_testkit_typed::{logging_test_kit::LoggingTestKit, TestKitSettings};

enum MasterCommand {
  SpawnJob(String),
  GracefulShutdown,
}

// GracefulStopDocSpec.scala L37-63: MasterControlProgram
fn master_control_program() -> Behavior<MasterCommand> {
  Behaviors::receive_with_signal(
    |context, message| match message {
      | MasterCommand::SpawnJob(job_name) => {
        context.log().info(&format!("Spawning job {job_name}!"));
        context.spawn(job(job_name.clone()), &job_name);
        Behaviors::same()
      },
      | MasterCommand::GracefulShutdown => {
        context.log().info("Initiating graceful shutdown...");
        Behaviors::stopped()
      },
    },
    |context, signal| match signal {
      | Signal::PostStop => {
        context.log().info("Master Control Program stopped");
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

// GracefulStopDocSpec.scala L68-78: Job
fn job(name: String) -> Behavior<Infallible> {
  Behaviors::receive_signal(move |context, signal| match signal {
    | Signal::PostStop => {
      context.log().info(&format!("Worker {name} stopped"));
      Behaviors::same()
    },
    | _ => Behaviors::unhandled(),
  })
}

/// Starts the sample system and waits until its guardian has spawned the jobs
/// `a` and `b`.
fn start_workers(name: &str) -> ActorSystem<MasterCommand> {
  let system = ActorSystem::new(master_control_program(), name, Arc::new(ChannelBoundary::new()));
  attach_wait_driver(system.classic());
  LoggingTestKit::info("Spawning job").with_message_regex("^Spawning job [ab]!$").with_occurrences(2).expect(
    &system,
    || {
      system.tell(MasterCommand::SpawnJob("a".to_owned()));
      system.tell(MasterCommand::SpawnJob("b".to_owned()));
    },
  );
  system
}

/// Runs `stop`, waits for the system to terminate, and asserts that both
/// workers and the master ran their `PostStop`.
fn assert_stops(system: &ActorSystem<MasterCommand>, stop: impl FnOnce()) {
  LoggingTestKit::info("stopped")
    .with_message_regex("^(Worker [ab]|Master Control Program) stopped$")
    .with_occurrences(3)
    .expect(system, || {
      stop();
      system.when_terminated().await_result(TestKitSettings::new().dilated(Duration::from_secs(3)));
    });
}

// "Graceful stop example" must "start some workers"
// (GracefulStopDocSpec.scala:145-162).
#[test]
fn start_some_workers() {
  let system = start_workers("B6700");

  assert_stops(&system, || {
    system.terminate();
  });
}

// "Graceful stop example" must "gracefully stop workers and master"
// (GracefulStopDocSpec.scala:164-180).
#[test]
fn gracefully_stop_workers_and_master() {
  let system = start_workers("B7700");

  LoggingTestKit::info("Initiating graceful shutdown...").expect(&system, || {
    assert_stops(&system, || system.tell(MasterCommand::GracefulShutdown));
  });
}
