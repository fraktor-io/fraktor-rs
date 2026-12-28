// SPDX-License-Identifier: Apache-2.0

//! Typed actor lifecycle, `stop`, `watch`, and `watch_with` example.
//!
//! Teaches:
//! - Stopping an actor gracefully with `Behaviors::stopped` and handling `Signal::PostStop`
//! - Stopping a child actor via `ActorContext::stop`
//! - Observing child termination with `ActorContext::watch` and `Signal::Terminated`
//! - Mapping child termination to a custom message with `ActorContext::watch_with`
//!
//! Pekko v2.0.0 source:
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/GracefulStopDocSpec.scala`
//! (`#master-actor`, `#worker-actor`, `#master-actor-watch`, `#master-actor-watchWith`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_lifecycle_watch`

use std::{
  convert::Infallible,
  io::{self, Write},
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn job(name: String, events: ActorRef<String>) -> Behavior<Infallible> {
  Behaviors::receive_signal(move |_ctx, signal| match signal {
    | Signal::PostStop => {
      events.tell(format!("job {name}: PostStop"));
      Behaviors::same()
    },
    | _ => Behaviors::unhandled(),
  })
}

enum MasterCommand {
  SpawnJob(String),
  GracefulShutdown,
}

fn master_control_program(events: ActorRef<String>) -> Behavior<MasterCommand> {
  let on_message_events = events.clone();
  Behaviors::receive_with_signal(
    move |ctx, message| match message {
      | MasterCommand::SpawnJob(name) => {
        on_message_events.tell(format!("master: spawn {name}"));
        let _child = ctx.spawn(job(name.clone(), on_message_events.clone()), &name);
        Behaviors::same()
      },
      | MasterCommand::GracefulShutdown => {
        on_message_events.tell("master: graceful shutdown".to_string());
        Behaviors::stopped()
      },
    },
    move |_ctx, signal| match signal {
      | Signal::PostStop => {
        events.tell("master: PostStop".to_string());
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

enum WatchCommand {
  SpawnAndStop(String),
}

fn watch_master(events: ActorRef<String>) -> Behavior<WatchCommand> {
  let on_message_events = events.clone();
  Behaviors::receive_with_signal(
    move |ctx, message| match message {
      | WatchCommand::SpawnAndStop(name) => {
        let child = ctx.spawn(job(name.clone(), on_message_events.clone()), &name);
        ctx.watch(&child);
        ctx.stop(&child);
        Behaviors::same()
      },
    },
    move |_ctx, signal| match signal {
      | Signal::Terminated(terminated) => {
        events.tell(format!("watch: Terminated({})", terminated.actor_ref().path().name()));
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

#[derive(Debug, PartialEq, Eq)]
struct JobDone(String);

#[derive(PartialEq, Eq)]
enum WatchWithCommand {
  SpawnAndStop { name: String, reply_to: ActorRef<JobDone> },
  JobTerminated { name: String, reply_to: ActorRef<JobDone> },
}

fn watch_with_master(events: ActorRef<String>) -> Behavior<WatchWithCommand> {
  Behaviors::receive(move |ctx, message| match message {
    | WatchWithCommand::SpawnAndStop { name, reply_to } => {
      let child = ctx.spawn(job(name.clone(), events.clone()), &name);
      ctx.watch_with(&child, WatchWithCommand::JobTerminated { name, reply_to });
      ctx.stop(&child);
      Behaviors::same()
    },
    | WatchWithCommand::JobTerminated { name, reply_to } => {
      reply_to.tell(JobDone(name));
      Behaviors::same()
    },
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut testkit = ActorTestKit::with_setup("typed-lifecycle-watch", setup);
  let events = testkit.create_test_probe::<String>();

  let master = testkit.spawn_named(master_control_program(events.actor_ref().clone()), "master");
  master.tell(MasterCommand::SpawnJob("worker-a".to_string()));
  writeln!(out, "{}", events.receive_message())?;
  master.tell(MasterCommand::GracefulShutdown);
  writeln!(out, "{}", events.receive_message())?;
  writeln!(out, "{}", events.receive_message())?;
  writeln!(out, "{}", events.receive_message())?;

  let watcher = testkit.spawn_named(watch_master(events.actor_ref().clone()), "watch-master");
  watcher.tell(WatchCommand::SpawnAndStop("watched-job".to_string()));
  writeln!(out, "{}", events.receive_message())?;
  writeln!(out, "{}", events.receive_message())?;

  let done_probe = testkit.create_test_probe::<JobDone>();
  let watch_with = testkit.spawn_named(watch_with_master(events.actor_ref().clone()), "watch-with-master");
  watch_with
    .tell(WatchWithCommand::SpawnAndStop { name: "tracked-job".to_string(), reply_to: done_probe.actor_ref().clone() });
  writeln!(out, "{}", events.receive_message())?;
  let done = done_probe.receive_message();
  writeln!(out, "watch_with: JobDone({})", done.0)?;

  testkit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
