// SPDX-License-Identifier: Apache-2.0

//! Classic chat room mini-application (`ChatRoom`, `Session`, `Gabbler`).
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_mini_chatroom`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  classic_mini_chatroom::{ChatRoom, RoomCommand},
  run_example,
};

fn run(out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("ClassicChatRoomDemo", Arc::new(ChannelBoundary::new()), setup);
  let room = system.actor_of_named(ChatRoom::props(), "chatroom").map_err(|e| io::Error::other(format!("{e:?}")))?;
  let gabbler = system
    .actor_of_named(ChatRoom::gabbler_props(Arc::clone(&log)), "gabbler")
    .map_err(|e| io::Error::other(format!("{e:?}")))?;

  room.tell(RoomCommand::GetSession { screen_name: "ol' Gabbler".into() }, gabbler);
  system.run_until_idle();

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(Duration::from_secs(5)).map_err(|e| io::Error::other(format!("{e:?}")))?;
  for line in log.lock().map_err(|_| io::Error::other("log poisoned"))?.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
