// SPDX-License-Identifier: Apache-2.0

//! Running a typed `ActorSystem` on the default `std` runtime with no explicit runtime setup.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Linking `fraktor-actor-typed` (`use fraktor_actor_typed as _;`) so `ActorSystem::create` / `create_with_setup` without a runtime setup uses the default `std` runtime
//! - Reusing `typed_adaptor_greeter` unchanged across the `std` and `tokio` adaptors
//! - Sending `tell`, awaiting a standalone `AskPattern::ask` reply synchronously, and waiting on `when_terminated`
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_adaptor_std_hello`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_system::configuration::LoggingSettings, logging::LogLevel};
use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, pattern::AskPattern};
use fraktor_examples::{
  run_example,
  typed_adaptor_greeter::{typed_adaptor_greeter, TypedGreeterCommand},
};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

fn run(out: &mut dyn Write) -> io::Result<()> {
  // Applications that keep default INFO logging can call `ActorSystem::create(typed_adaptor_greeter(), name)` directly.
  // Passing only `LoggingSettings` leaves the runtime unspecified so the default `std` runtime is selected.
  let logging = LoggingSettings::defaults().with_log_level(LogLevel::Off);
  let system = ActorSystem::create_with_setup(typed_adaptor_greeter(), "typed-adaptor-std-hello", logging)
    .map_err(|err| io::Error::other(format!("failed to start the typed actor system: {err}")))?;

  system.tell(TypedGreeterCommand::RecordHello("fraktor".to_string()));
  let reply = AskPattern::ask(system.guardian(), OPERATION_TIMEOUT, system.scheduler().as_ref(), |reply_to| {
    TypedGreeterCommand::AskGreeting { name: "fraktor".to_string(), reply_to }
  })
  .try_await_result(OPERATION_TIMEOUT)
  .map_err(|err| io::Error::other(format!("std typed ask failed: {err}")))?;

  system
    .when_terminated()
    .try_await_result(OPERATION_TIMEOUT)
    .map_err(|err| io::Error::other(format!("std typed actor system termination failed: {err}")))?;

  writeln!(out, "adaptor=std")?;
  writeln!(out, "tell={}", reply.last_hello)?;
  writeln!(out, "ask={}", reply.greeting)?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
