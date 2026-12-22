// SPDX-License-Identifier: Apache-2.0

//! Minimal smoke example for `fraktor-examples`.
//!
//! Teaches:
//! - Creating a classic `ActorSystem` with `ChannelBoundary`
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

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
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

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("smoke-hello", Arc::new(ChannelBoundary::new()), setup);
  let props = Props::new(move || GreeterActor { replies: Arc::clone(&replies) });
  let greeter = system.actor_of(props);

  greeter.tell("fraktor".to_string(), system.dead_letters());
  system.run_until_idle();

  let reply = rx.try_recv().map_err(|err| io::Error::other(format!("greeter did not emit a reply: {err}")))?;
  writeln!(out, "{reply}")?;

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
