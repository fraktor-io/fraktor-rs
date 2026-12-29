// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/GracefulStopDocTest.java`.
//!
//! Upstream only compiles its samples. The port runs them on a real system.
//! Nothing upstream stops a `Job` of the two watch samples, so the tests stop
//! one through the classic system.

use std::{
  convert::Infallible,
  fmt::Display,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  logging::LoggerOps,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestKitSettings};

/// `getContext().getSystem().log().info(template, args)`.
fn log_info<T: 'static>(context: &dyn ActorContext<T>, template: &str, args: &[&dyn Display]) {
  context.system().as_typed_system().expect("the actor runs in a live system").log().info_n(template, args);
}

/// `Job` (`GracefulStopDocTest.java:109-133`), whose protocol has no message.
fn job(name: String) -> Behavior<Infallible> {
  Behaviors::receive_signal(move |context, signal| match signal {
    | Signal::PostStop => {
      log_info(context, "Worker {} stopped", &[&name]);
      Behaviors::same()
    },
    | _ => Behaviors::unhandled(),
  })
}

/// Logs the job and spawns it, as all three `onSpawnJob` methods begin.
fn spawn_job<T: 'static>(context: &mut dyn ActorContext<T>, name: &str) -> ActorRef<Infallible> {
  log_info(context, "Spawning job {}!", &[&name]);
  context.spawn(job(name.to_owned()), name)
}

/// `MasterControlProgram.Command` (`GracefulStopDocTest.java:39-51`).
enum Command {
  SpawnJob(&'static str),
  GracefulShutdown,
}

/// `MasterControlProgram` (`GracefulStopDocTest.java:37-88`).
fn master_control_program() -> Behavior<Command> {
  Behaviors::receive_with_signal(
    |context, command| match command {
      | Command::SpawnJob(name) => {
        spawn_job(context, name);
        Behaviors::same()
      },
      | Command::GracefulShutdown => {
        log_info(context, "Initiating graceful shutdown...", &[]);

        // Here it can perform graceful stop (possibly asynchronous) and when completed
        // return `Behaviors::stopped()` here or after receiving another message.
        Behaviors::stopped()
      },
    },
    |context, signal| match signal {
      | Signal::PostStop => {
        log_info(context, "Master Control Program stopped", &[]);
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

struct SpawnJob(&'static str);

/// `IllustrateWatch.MasterControlProgram` (`GracefulStopDocTest.java:139-178`).
fn watching_master_control_program() -> Behavior<SpawnJob> {
  Behaviors::receive_with_signal(
    |context, SpawnJob(name)| {
      let job = spawn_job(context, name);
      context.watch(&job);
      Behaviors::same()
    },
    |context, signal| match signal.terminated() {
      | Some(terminated) => {
        log_info(context, "Job stopped: {}", &[&terminated.actor_ref().path().name()]);
        Behaviors::same()
      },
      | None => Behaviors::unhandled(),
    },
  )
}

/// `IllustrateWatchWith.MasterControlProgram.Command`
/// (`GracefulStopDocTest.java:186-214`).
#[derive(PartialEq)]
enum WatchWithCommand {
  SpawnJob { name: &'static str, reply_to_when_done: ActorRef<JobDone> },
  JobTerminated { name: &'static str, reply_to_when_done: ActorRef<JobDone> },
}

#[derive(Debug, PartialEq)]
struct JobDone(&'static str);

/// `IllustrateWatchWith.MasterControlProgram` (`GracefulStopDocTest.java:184-244`).
fn watching_with_master_control_program() -> Behavior<WatchWithCommand> {
  Behaviors::receive(|context, command| {
    match command {
      | WatchWithCommand::SpawnJob { name, reply_to_when_done } => {
        let job = spawn_job(context, name);
        context.watch_with(&job, WatchWithCommand::JobTerminated { name, reply_to_when_done });
      },
      | WatchWithCommand::JobTerminated { name, reply_to_when_done } => {
        log_info(context, "Job stopped: {}", &[&name]);
        reply_to_when_done.tell(JobDone(name));
      },
    }
    Behaviors::same()
  })
}

/// Stops the job `name` of `master` from outside.
fn stop_job<T>(kit: &ActorTestKit, master: &ActorRef<T>, name: &str) {
  let job = ActorRefResolver::get(kit.system()).resolve_actor_ref::<Infallible>(&format!("{}/{name}", master.path()));
  kit.system().classic().downgrade().stop(&job.classic_ref().expect("a job is a classic actor"));
}

// `main` (GracefulStopDocTest.java:92-105). Upstream sleeps so that the jobs
// have started before the shutdown; the master has spawned both when it takes
// the shutdown, so the port does not wait.
#[test]
fn the_master_ends_the_system_after_its_jobs_have_stopped() {
  let settings = TestKitSettings::new();
  let system = ActorSystem::new(master_control_program(), "B6700", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(system.classic());
  let log = Arc::new(Mutex::new(Vec::new()));
  let recorder = Arc::clone(&log);

  // the source of the logger of the system; the coordinated shutdown logs too
  LoggingTestKit::info("")
    .with_source("ActorSystem(B6700)")
    .with_occurrences(6)
    .with_custom(move |event| {
      recorder.lock().expect("lock log").extend(event.message().map(str::to_owned));
      true
    })
    .expect(&system, || {
      system.tell(Command::SpawnJob("a"));
      system.tell(Command::SpawnJob("b"));
      system.tell(Command::GracefulShutdown);
      system.when_terminated().await_result(settings.dilated(Duration::from_secs(3)));
    });

  let mut log = log.lock().expect("lock log");
  // the jobs stop in any order
  log[3..5].sort();
  assert_eq!(
    *log,
    [
      "Spawning job a!",
      "Spawning job b!",
      "Initiating graceful shutdown...",
      "Worker a stopped",
      "Worker b stopped",
      "Master Control Program stopped",
    ]
  );
}

// `IllustrateWatch` (GracefulStopDocTest.java:137-180).
#[test]
fn a_watching_master_is_told_which_job_stopped() {
  let mut kit = ActorTestKit::new("IllustrateWatch");
  let master = kit.spawn(watching_master_control_program());
  LoggingTestKit::info("Spawning job b!").expect(kit.system(), || {
    master.tell(SpawnJob("a"));
    master.tell(SpawnJob("b"));
  });

  // job "a" exists, as the master already spawns "b"
  LoggingTestKit::info("Worker a stopped").expect(kit.system(), || {
    LoggingTestKit::info("Job stopped: a").expect(kit.system(), || stop_job(&kit, &master, "a"));
  });
  LoggingTestKit::info("Spawning job c!").expect(kit.system(), || master.tell(SpawnJob("c")));
  kit.shutdown_test_kit();
}

// `IllustrateWatchWith` (GracefulStopDocTest.java:182-246).
#[test]
fn a_master_that_watches_with_a_message_replies_when_the_job_is_done() {
  let mut kit = ActorTestKit::new("IllustrateWatchWith");
  let done = kit.create_test_probe::<JobDone>();
  let master = kit.spawn(watching_with_master_control_program());
  LoggingTestKit::info("Spawning job b!").expect(kit.system(), || {
    for name in ["a", "b"] {
      master.tell(WatchWithCommand::SpawnJob { name, reply_to_when_done: done.actor_ref().clone() });
    }
  });

  LoggingTestKit::info("Job stopped: a").expect(kit.system(), || stop_job(&kit, &master, "a"));
  done.expect_message(JobDone("a"));
  done.expect_no_message();
  kit.shutdown_test_kit();
}
