// SPDX-License-Identifier: Apache-2.0

//! Choosing the `tokio` adaptor (`fraktor-actor-adaptor-tokio`) for a classic actor system.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Driving a classic `ActorSystem` on a Tokio runtime via `fraktor_actor::adaptor::spawn_system`
//! - Reusing `AdaptorGreeterActor` identically across `std` and `tokio` adaptors
//! - Calling `tell` and awaiting an `ask` reply inside an `async fn` with `.await`, bounded by `tokio::time::timeout`
//!
//! Run:
//! `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio`

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor::adaptor::spawn_system;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  adaptor_greeter::{AdaptorGreeterActor, GreeterCommand, GreeterReply},
  run_example,
};
use tokio::{runtime::Builder, time::timeout};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

async fn ask_greeting(greeter: ActorRef, name: String) -> io::Result<GreeterReply> {
  let reply_message = timeout(OPERATION_TIMEOUT, greeter.ask(GreeterCommand::AskGreeting(name)))
    .await
    .map_err(|_| io::Error::other("tokio ask timed out"))?
    .map_err(|err| io::Error::other(format!("tokio ask failed: {err}")))?;
  reply_message.downcast_ref::<GreeterReply>().cloned().ok_or_else(|| io::Error::other("unexpected reply payload type"))
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let executor = Builder::new_current_thread()
    .enable_time()
    .build()
    .map_err(|err| io::Error::other(format!("failed to build tokio runtime: {err}")))?;

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let (running, (greeter, dead_letters)) = spawn_system(executor.handle(), "adaptor-tokio-hello", setup, |system| {
    (system.actor_of(AdaptorGreeterActor::props()), system.dead_letters())
  });

  let outcome = executor.block_on(async {
    greeter.tell(GreeterCommand::RecordHello("fraktor".to_string()), dead_letters);
    let ask_result = ask_greeting(greeter, "fraktor".to_string()).await;
    let shutdown_result = timeout(OPERATION_TIMEOUT, running.shutdown())
      .await
      .map_err(|_| io::Error::other("tokio actor system shutdown timed out"))
      .and_then(|joined| joined.map_err(|err| io::Error::other(format!("tokio driver join failed: {err}"))))
      .and_then(|terminated| {
        terminated.map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))
      });
    let reply = ask_result?;
    shutdown_result?;
    Ok::<_, io::Error>(reply)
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
