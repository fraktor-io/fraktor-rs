// SPDX-License-Identifier: Apache-2.0

//! Classic `stash` / `unstash_all` protocol example.
//!
//! Teaches:
//! - Stashing messages received while an actor is in a closed state with `ActorContext::stash`
//! - Replaying stashed messages in FIFO order on state transition with `ActorContext::unstash_all`
//! - Combining `stash` / `unstash_all` with `push_behavior` / `pop_behavior`
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#stash`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_stash_protocol`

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
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_examples::run_example;
struct Open;
struct Close;
struct WriteCmd(&'static str);

struct ActorWithProtocol {
  log: Arc<Mutex<mpsc::Sender<String>>>,
}

fn emit(tx: &Arc<Mutex<mpsc::Sender<String>>>, line: impl Into<String>) {
  if let Ok(guard) = tx.lock() {
    let _sent = guard.send(line.into());
  }
}

impl Actor for ActorWithProtocol {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Open>() {
      emit(&self.log, "state: closed -> open");
      ctx.unstash_all();
      let open_log = Arc::clone(&self.log);
      ctx.push_behavior(move |open_ctx: &mut ActorContext<'_>, open_msg: Message| {
        if let Some(WriteCmd(payload)) = open_msg.downcast_ref::<WriteCmd>() {
          emit(&open_log, format!("write: {payload}"));
        } else if open_msg.is::<Close>() {
          emit(&open_log, "state: open -> closed");
          open_ctx.unstash_all();
          open_ctx.pop_behavior();
        } else {
          open_ctx.stash();
        }
        Ok(())
      });
    } else {
      if let Some(WriteCmd(payload)) = message.downcast_ref::<WriteCmd>() {
        emit(&self.log, format!("stashed: {payload}"));
      }
      ctx.stash();
    }
    Ok(())
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let log = Arc::new(Mutex::new(tx));

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-stash-protocol", Arc::new(ChannelBoundary::new()), setup);
  let actor_log = Arc::clone(&log);
  let protocol = system.actor_of(Props::new(move || ActorWithProtocol { log: Arc::clone(&actor_log) }));
  let no_sender = system.dead_letters();

  protocol.tell(WriteCmd("first"), no_sender.clone());
  protocol.tell(WriteCmd("second"), no_sender.clone());
  protocol.tell(Open, no_sender.clone());
  protocol.tell(WriteCmd("third"), no_sender.clone());
  protocol.tell(Close, no_sender.clone());
  protocol.tell(WriteCmd("fourth"), no_sender.clone());
  protocol.tell(Open, no_sender);
  system.run_until_idle();

  while let Ok(line) = rx.try_recv() {
    writeln!(out, "{line}")?;
  }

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
