// SPDX-License-Identifier: Apache-2.0

//! Running a typed `ActorSystem` on a Tokio runtime via `ActorSystem::create_with_setup` and `TokioRuntimeSetup`.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Starting a typed `ActorSystem` on Tokio with `ActorSystem::create_with_setup` and `TokioRuntimeSetup::new(Handle::current())`
//! - Reusing `typed_adaptor_greeter` unchanged across the `std` and `tokio` adaptors
//! - Sending `tell`, awaiting `AskPattern::ask`, and awaiting `system.when_terminated().await` before exiting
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
  run_example,
  typed_adaptor_greeter::{typed_adaptor_greeter, TypedGreeterCommand},
};
use tokio::{
  runtime::{Builder, Handle},
  time::timeout,
};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

fn run(out: &mut dyn Write) -> io::Result<()> {
  let executor = Builder::new_current_thread()
    .enable_time()
    .build()
    .map_err(|err| io::Error::other(format!("failed to build tokio runtime: {err}")))?;

  let outcome = executor.block_on(async {
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .and(TokioRuntimeSetup::new(Handle::current()));
    let system = ActorSystem::create_with_setup(typed_adaptor_greeter(), "typed-adaptor-tokio-hello", setup)
      .map_err(|err| io::Error::other(format!("failed to start the typed actor system: {err}")))?;

    system.tell(TypedGreeterCommand::RecordHello("fraktor".to_string()));
    let ask_result = timeout(
      OPERATION_TIMEOUT,
      AskPattern::ask(system.guardian(), OPERATION_TIMEOUT, system.scheduler().as_ref(), |reply_to| {
        TypedGreeterCommand::AskGreeting { name: "fraktor".to_string(), reply_to }
      }),
    )
    .await
    .map_err(|_| io::Error::other("tokio typed ask timed out"))
    .and_then(|res| res.map_err(|err| io::Error::other(format!("tokio typed ask failed: {err}"))));

    match ask_result {
      | Ok(reply) => {
        timeout(OPERATION_TIMEOUT, system.when_terminated())
          .await
          .map_err(|_| io::Error::other("tokio typed actor system termination timed out"))?;
        Ok(reply)
      },
      | Err(err) => {
        let _terminated = timeout(OPERATION_TIMEOUT, system.terminate()).await;
        Err(err)
      },
    }
  });
  executor.shutdown_timeout(OPERATION_TIMEOUT);
  let reply = outcome?;

  writeln!(out, "adaptor=tokio")?;
  writeln!(out, "tell={}", reply.last_hello)?;
  writeln!(out, "ask={}", reply.greeting)?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
