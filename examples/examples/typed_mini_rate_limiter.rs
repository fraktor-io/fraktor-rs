// SPDX-License-Identifier: Apache-2.0

//! Grant one permit per fixed-delay refill and serve a bounded wait queue in arrival order.
//!
//! This fraktor extension has no Pekko source example.
//!
//! Run with `cargo run -p fraktor-examples --example typed_mini_rate_limiter`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_mini_rate_limiter::{rate_limiter, Command, Permit, Request},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-mini-rate-limiter", setup);
  let permits = kit.create_test_probe::<Permit>();
  let interval = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let limiter = kit.spawn_named(rate_limiter(interval), "limiter");

  for id in 1..=4 {
    limiter.tell(Command::Acquire(Request { id, reply_to: permits.actor_ref().clone() }));
  }
  for permit in permits.receive_messages(4) {
    match permit {
      | Permit::Granted(id) => writeln!(out, "request {id}: granted")?,
      | Permit::QueueFull(id) => writeln!(out, "request {id}: rejected (queue full)")?,
    }
  }

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
