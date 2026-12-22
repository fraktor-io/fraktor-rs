// SPDX-License-Identifier: Apache-2.0

//! Choosing the `std` adaptor (`fraktor-actor-adaptor-std`) for a classic actor system.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Wiring a classic `ActorSystem` with `ChannelBoundary` and `fraktor_actor_adaptor_std::SystemClock`
//! - Reusing `AdaptorGreeterActor` identically across `std` and `tokio` adaptors
//! - Sending a fire-and-forget `tell` and awaiting an `ask` reply synchronously
//!
//! Run:
//! `cargo run -p fraktor-examples --example adaptor_std_hello`

use std::{
  io::{self, Write},
  sync::Arc,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  adaptor_greeter::{AdaptorGreeterActor, GreeterCommand, GreeterReply},
  run_example,
};

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("adaptor-std-hello", Arc::new(ChannelBoundary::new()), setup);
  system.set_clock(Arc::new(SystemClock::new()));
  system.attach_wait_driver();

  let greeter = system.actor_of(AdaptorGreeterActor::props());
  greeter.tell(GreeterCommand::RecordHello("fraktor".to_string()), system.dead_letters());

  let reply_message = greeter
    .ask(GreeterCommand::AskGreeting("fraktor".to_string()))
    .try_await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("std ask failed: {err}")))?;
  let reply =
    reply_message.downcast_ref::<GreeterReply>().ok_or_else(|| io::Error::other("unexpected reply payload type"))?;

  writeln!(out, "adaptor=std")?;
  writeln!(out, "tell={}", reply.last_hello)?;
  writeln!(out, "ask={}", reply.greeting)?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
