// SPDX-License-Identifier: Apache-2.0

//! Running a classic `ActorSystem` on the default `std` runtime with no explicit runtime setup.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Linking `fraktor-actor` (`use fraktor_actor as _;`) so `ActorSystem::create` / `create_with_setup` without a runtime setup uses the default `std` runtime
//! - Reusing `AdaptorGreeterActor` identically across `std` and `tokio` adaptors
//! - Sending a fire-and-forget `tell` and awaiting an `ask` reply synchronously
//!
//! Run:
//! `cargo run -p fraktor-examples --example adaptor_std_hello`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
};
use fraktor_examples::{
  adaptor_greeter::{AdaptorGreeterActor, GreeterCommand, GreeterReply},
  run_example,
};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

fn run(out: &mut dyn Write) -> io::Result<()> {
  let logging = LoggingSettings::defaults().with_log_level(LogLevel::Off);
  let mut system = ActorSystem::create_with_setup("adaptor-std-hello", logging)
    .map_err(|err| io::Error::other(format!("failed to start the actor system: {err}")))?;

  let greeter = system.actor_of(AdaptorGreeterActor::props());
  greeter.tell(GreeterCommand::RecordHello("fraktor".to_string()), system.dead_letters());

  let reply_message = greeter
    .ask(GreeterCommand::AskGreeting("fraktor".to_string()))
    .try_await_result(OPERATION_TIMEOUT)
    .map_err(|err| io::Error::other(format!("std ask failed: {err}")))?;
  let reply =
    reply_message.downcast_ref::<GreeterReply>().ok_or_else(|| io::Error::other("unexpected reply payload type"))?;

  writeln!(out, "adaptor=std")?;
  writeln!(out, "tell={}", reply.last_hello)?;
  writeln!(out, "ask={}", reply.greeting)?;

  system
    .terminate()
    .try_await_result(OPERATION_TIMEOUT)
    .map_err(|err| io::Error::other(format!("std actor system termination failed: {err}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
