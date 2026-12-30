// SPDX-License-Identifier: Apache-2.0

//! Minimal smoke example for `fraktor-examples`.
//!
//! Teaches:
//! - Creating a classic `ActorSystem` on the default `std` runtime with `ActorSystem::create_with_setup`
//! - Spawning a classic `Actor` with `Props::new`
//! - Sending a message, receiving a deterministic result, and terminating cleanly
//!
//! Run:
//! `cargo run -p fraktor-examples --example smoke_hello`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  supervision::ActorError,
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_examples::run_example;

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

struct GreeterActor {
  replies: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for GreeterActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(name) = message.downcast_ref::<String>() {
      let greeting = format!("hello, {name}");
      if let Ok(tx) = self.replies.lock() {
        let _sent = tx.send(greeting);
      }
    };
    Ok(())
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let replies = Arc::new(Mutex::new(tx));

  let logging = LoggingSettings::defaults().with_log_level(LogLevel::Off);
  let mut system = ActorSystem::create_with_setup("smoke-hello", logging)
    .map_err(|err| io::Error::other(format!("failed to start the actor system: {err}")))?;
  let props = Props::new(move || GreeterActor { replies: Arc::clone(&replies) });
  let greeter = system.actor_of(props);

  greeter.tell("fraktor".to_string(), system.dead_letters());

  let reply = rx
    .recv_timeout(OPERATION_TIMEOUT)
    .map_err(|err| io::Error::other(format!("greeter did not emit a reply: {err}")))?;
  writeln!(out, "{reply}")?;

  system
    .terminate()
    .try_await_result(OPERATION_TIMEOUT)
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
