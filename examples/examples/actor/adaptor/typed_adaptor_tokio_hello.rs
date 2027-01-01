// SPDX-License-Identifier: Apache-2.0

//! Running a typed `ActorSystem` on a Tokio runtime via `ActorSystem::create_with_setup` and `TokioRuntimeSetup`.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Starting a typed `ActorSystem` on the runtime of `#[tokio::main]` with `ActorSystem::create_with_setup` and `TokioRuntimeSetup::try_current()`
//! - Reusing `typed_adaptor_greeter` unchanged across the `std` and `tokio` adaptors
//! - Sending `tell`, awaiting `AskPattern::ask`, and awaiting `system.when_terminated()` before exiting
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, pattern::AskPattern};
use fraktor_examples::{
  run_example_async,
  typed_adaptor_greeter::{typed_adaptor_greeter, TypedGreeterCommand},
};
use tokio::time::timeout;

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

async fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .and(TokioRuntimeSetup::try_current().map_err(io::Error::other)?);
  let system = ActorSystem::create_with_setup(typed_adaptor_greeter(), "typed-adaptor-tokio-hello", setup)
    .map_err(io::Error::other)?;

  system.tell(TypedGreeterCommand::RecordHello("fraktor".to_string()));
  let reply = AskPattern::ask(system.guardian(), OPERATION_TIMEOUT, system.scheduler().as_ref(), |reply_to| {
    TypedGreeterCommand::AskGreeting { name: "fraktor".to_string(), reply_to }
  })
  .await
  .map_err(io::Error::other)?;

  // The guardian stops after its reply, which ends the system.
  timeout(OPERATION_TIMEOUT, system.when_terminated()).await?.map_err(io::Error::other)?;

  writeln!(out, "adaptor=tokio")?;
  writeln!(out, "tell={}", reply.last_hello)?;
  writeln!(out, "ask={}", reply.greeting)
}

#[tokio::main]
async fn main() -> io::Result<()> {
  run_example_async(run).await
}
