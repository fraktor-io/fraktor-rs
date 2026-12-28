// SPDX-License-Identifier: Apache-2.0

//! Typed graceful stop: a coordinator stops its worker first and itself after the worker has terminated.
//!
//! Teaches:
//! - Stopping a typed actor with `graceful_stop_with` and a custom stop command
//!   (`CoordinatorCommand::Shutdown`) via `TypedActorRefOps::to_classic`
//! - A typed coordinator that spawns and watches its worker, stops it with `ActorContext::stop`,
//!   transitions to a shutting-down behavior to reject new jobs, and returns `Behaviors::stopped`
//!   once the worker's `Signal::Terminated` arrives
//! - Completing with `true` once the coordinator stops, or `AskError::AskTimedOut` on timeout
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#gracefulStop-actor`, `#gracefulStop`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_graceful_stop`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::graceful_stop_with;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_typed_kernel::adapter::typed::TypedActorRefOps;
use fraktor_examples::{
  run_example,
  typed_graceful_stop::{coordinator, CoordinatorCommand, JobReply},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-graceful-stop", setup);
  let replies = kit.create_test_probe::<JobReply>();
  let coord = kit.spawn_named(coordinator(), "coordinator");
  let classic_coord =
    coord.to_classic().ok_or_else(|| io::Error::other("typed coordinator has no classic reference"))?;

  coord.tell(CoordinatorCommand::Job { reply_to: replies.actor_ref().clone() });
  kit.system_mut().run_until_idle();

  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(5));
  let stopped = graceful_stop_with(&classic_coord, timeout, Message::new(CoordinatorCommand::Shutdown));
  coord.tell(CoordinatorCommand::Job { reply_to: replies.actor_ref().clone() });
  kit.system_mut().run_until_idle();

  let wait = kit.test_kit_settings().dilated(Duration::from_secs(6));
  match stopped.try_await_result(wait) {
    | Ok(stopped) => writeln!(out, "stopped: {stopped}")?,
    | Err(AskError::AskTimedOut(_)) => writeln!(out, "the coordinator was not stopped within 5 seconds")?,
    | Err(err) => return Err(io::Error::other(format!("graceful stop failed: {err:?}"))),
  }

  let reply = replies.receive_message();
  writeln!(out, "reply to a job while shutting down: {}", reply.as_str())?;
  writeln!(out, "coordinator terminated: {}", kit.system().classic().is_actor_terminated(&classic_coord))?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
