// SPDX-License-Identifier: Apache-2.0

//! Typed `ActorContext::set_receive_timeout` and `ActorContext::cancel_receive_timeout` example.
//!
//! Teaches:
//! - Setting an initial receive timeout in `Behaviors::setup` with `ActorContext::set_receive_timeout`
//! - Updating the receive timeout in response to a protocol message (`TimeoutCommand::Hello`)
//! - Resetting the receive timeout when another protocol message (`TimeoutCommand::Ping`) arrives
//! - Handling the custom timeout message (`TimeoutCommand::IdleTimeout`) and disabling further
//!   timeouts with `ActorContext::cancel_receive_timeout`
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#receive-timeout`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_receive_timeout`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_port::Clock;
use fraktor_actor_typed::{actor_system::ActorSystem, behavior::Behaviors};
use fraktor_examples::{
  run_example,
  typed_receive_timeout::{timeout_actor, TimeoutCommand, TimeoutEvent},
  typed_scheduler::ManualClock,
};

fn run(out: &mut dyn Write) -> io::Result<()> {
  let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system =
    ActorSystem::with_setup(Behaviors::empty::<()>(), "typed-receive-timeout", Arc::new(ChannelBoundary::new()), setup);
  let clock = Arc::new(ManualClock::new());
  system.classic().set_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let observer_log = Arc::clone(&log);
  let observer = system
    .system_actor_of(
      Behaviors::receive_message(move |event: TimeoutEvent| {
        if let Ok(mut entries) = observer_log.lock() {
          entries.push(event.format_line());
        }
        Behaviors::same()
      }),
      "timeout-observer",
    )
    .map_err(|err| io::Error::other(format!("failed to spawn observer: {err:?}")))?;

  let actor = system
    .system_actor_of(timeout_actor(observer, Duration::from_millis(30), Duration::from_millis(100)), "timeout-actor")
    .map_err(|err| io::Error::other(format!("failed to spawn timeout actor: {err:?}")))?;
  system.run_until_idle();

  clock.advance(Duration::from_millis(20));
  system.run_until_idle();

  actor.tell(TimeoutCommand::Hello);
  system.run_until_idle();

  clock.advance(Duration::from_millis(60));
  actor.tell(TimeoutCommand::Ping);
  system.run_until_idle();

  clock.advance(Duration::from_millis(60));
  system.run_until_idle();

  clock.advance(Duration::from_millis(40));
  system.run_until_idle();

  clock.advance(Duration::from_millis(200));
  system.run_until_idle();

  let entries = log.lock().map_err(|err| io::Error::other(format!("log lock poisoned: {err}")))?;
  for line in entries.iter() {
    writeln!(out, "{line}")?;
  }
  drop(entries);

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
