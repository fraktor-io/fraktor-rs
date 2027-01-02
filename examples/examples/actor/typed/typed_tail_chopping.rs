// SPDX-License-Identifier: Apache-2.0

//! Send a backup request if the primary has yet to reply, and return the first result.
//! Use a final timer to finish when neither target replies.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/TailChopping.scala`
//! (`#behavior`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_tail_chopping`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_examples::{
  run_example,
  typed_tail_chopping::{tail_chopping, Lookup, Outcome},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ManualTime::config().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-tail-chopping", setup);
  let manual_time = ManualTime::from_system(kit.system());
  let primary = kit.spawn_named(Behaviors::ignore(), "silent-primary");
  let silent_backup = kit.spawn_named(Behaviors::ignore(), "silent-backup");
  let replica = kit.spawn_named(
    Behaviors::receive_message(|Lookup { reply_to }| {
      reply_to.tell("replica result");
      Behaviors::same()
    }),
    "replica",
  );
  let outcomes = kit.create_test_probe::<Outcome>();
  let next_request_after = Duration::from_millis(120);
  let final_timeout = Duration::from_millis(200);

  for (label, backup) in [("backup", replica), ("both silent", silent_backup)] {
    kit.spawn(tail_chopping(primary.clone(), backup, next_request_after, final_timeout, outcomes.actor_ref().clone()));
    manual_time.time_passes(next_request_after);
    manual_time.time_passes(final_timeout);
    match outcomes.receive_message() {
      | Outcome::Found(value) => writeln!(out, "{label}: {value}")?,
      | Outcome::TimedOut => writeln!(out, "{label}: timed out")?,
    }
  }

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
