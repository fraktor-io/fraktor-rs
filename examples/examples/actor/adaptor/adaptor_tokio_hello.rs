// SPDX-License-Identifier: Apache-2.0

//! Choosing the `tokio` adaptor (`fraktor-actor-adaptor-tokio`) for a classic actor system.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Starting a classic `ActorSystem` on the runtime of `#[tokio::main]` with `ActorSystem::create_with_setup` and `TokioRuntimeSetup::try_current()`
//! - Reusing `AdaptorGreeterActor` identically across `std` and `tokio` adaptors
//! - Calling `tell` and awaiting an `ask` reply with `.await`, bounded by `tokio::time::timeout`
//!
//! Run:
//! `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_examples::{
  adaptor_greeter::{AdaptorGreeterActor, GreeterCommand, GreeterReply},
  run_example_async,
};
use tokio::time::timeout;

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

async fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .and(TokioRuntimeSetup::try_current().map_err(io::Error::other)?);
  let mut system = ActorSystem::create_with_setup("adaptor-tokio-hello", setup).map_err(io::Error::other)?;
  let greeter = system.actor_of(AdaptorGreeterActor::props());

  greeter.tell(GreeterCommand::RecordHello("fraktor".to_string()), system.dead_letters());
  let message = timeout(OPERATION_TIMEOUT, greeter.ask(GreeterCommand::AskGreeting("fraktor".to_string())))
    .await?
    .map_err(io::Error::other)?;
  let reply =
    message.downcast_ref::<GreeterReply>().ok_or_else(|| io::Error::other("unexpected reply payload type"))?;

  timeout(OPERATION_TIMEOUT, system.terminate()).await?;

  writeln!(out, "adaptor=tokio")?;
  writeln!(out, "tell={}", reply.last_hello)?;
  writeln!(out, "ask={}", reply.greeting)
}

#[tokio::main]
async fn main() -> io::Result<()> {
  run_example_async(run).await
}
