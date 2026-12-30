// SPDX-License-Identifier: Apache-2.0

//! Runs the typed actors of the stream examples on the calling thread and prints what they report.

use std::{
  io::{self, Write},
  mem,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup},
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};

/// A typed actor system with one actor that keeps the lines other actors report to it.
pub struct TypedActorRunner {
  system: ActorSystem<()>,
  lines: Arc<Mutex<Vec<String>>>,
  output: ActorRef<String>,
}

impl TypedActorRunner {
  /// Starts the actor system `name` on `boundary` without log output.
  ///
  /// # Errors
  ///
  /// Returns an I/O error when the actor that keeps the lines cannot be started.
  pub fn start(name: &str, boundary: Arc<dyn ShardBoundary>) -> io::Result<Self> {
    let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let system = ActorSystem::with_setup(Behaviors::empty(), name, boundary, setup);
    let lines = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&lines);
    let recorder = Behaviors::receive_message_with_same(move |line| {
      recorded.lock().unwrap_or_else(PoisonError::into_inner).push(line);
    });
    let output = system.system_actor_of(recorder, "recorder").map_err(io::Error::other)?;
    Ok(Self { system, lines, output })
  }

  /// Returns the actor system.
  #[must_use]
  pub const fn system(&self) -> &ActorSystem<()> {
    &self.system
  }

  /// Returns the address that takes the lines to print.
  #[must_use]
  pub fn output(&self) -> ActorRef<String> {
    self.output.clone()
  }

  /// Starts `behavior` as the actor `name`.
  ///
  /// # Errors
  ///
  /// Returns an I/O error when the system refuses the actor, for example because `name` is taken.
  pub fn spawn<M: Send + 'static>(&self, behavior: Behavior<M>, name: &str) -> io::Result<ActorRef<M>> {
    self.system.system_actor_of(behavior, name).map_err(io::Error::other)
  }

  /// Runs the actors until they have no more work, and writes each line they reported after `[section]`.
  ///
  /// # Errors
  ///
  /// Returns any I/O error raised while writing to `out`.
  pub fn print(&mut self, out: &mut dyn Write, section: &str) -> io::Result<()> {
    self.system.run_until_idle();
    let lines = mem::take(&mut *self.lines.lock().unwrap_or_else(PoisonError::into_inner));
    lines.iter().try_for_each(|line| writeln!(out, "[{section}] {line}"))
  }

  /// Terminates the actor system and waits for its end.
  ///
  /// # Errors
  ///
  /// Returns an I/O error when the system does not end in time.
  pub fn close(&mut self) -> io::Result<()> {
    self.system.close().map_err(io::Error::other)
  }
}
