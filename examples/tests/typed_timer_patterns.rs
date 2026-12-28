// SPDX-License-Identifier: Apache-2.0

//! Run the timer examples' behaviors in a real typed actor system.

use std::{num::NonZeroUsize, time::Duration};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_examples::{
  typed_mini_rate_limiter::{rate_limiter, Command as LimiterCommand, Permit, Request},
  typed_tail_chopping::{tail_chopping, Lookup, Outcome},
  typed_timer_buncher::{buncher, Command as BuncherCommand},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const WAIT_LIMIT: Duration = Duration::from_secs(1);

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

#[test]
fn buncher_flushes_partial_batch_at_timeout() {
  let mut kit = quiet_kit("BuncherTimeout");
  let batches = kit.create_test_probe::<Vec<String>>();
  let after = kit.test_kit_settings().dilated(Duration::from_millis(80));
  let max_size = NonZeroUsize::new(3).expect("nonzero batch size");
  let buncher = kit.spawn(buncher(batches.actor_ref().clone(), max_size, after));

  buncher.tell(BuncherCommand::Add("one".to_owned()));
  buncher.tell(BuncherCommand::Add("two".to_owned()));
  batches.expect_message_within(WAIT_LIMIT, vec!["one".to_owned(), "two".to_owned()]);
  batches.expect_no_message_within(after);

  kit.shutdown_test_kit();
}

#[test]
fn buncher_with_max_size_one_keeps_both_items_until_the_first_deadline() {
  let mut kit = quiet_kit("BuncherOne");
  let batches = kit.create_test_probe::<Vec<String>>();
  let settings = kit.test_kit_settings();
  let after = settings.dilated(Duration::from_millis(500));
  let before_deadline = settings.dilated(Duration::from_millis(30));
  let buncher = kit.spawn(buncher(batches.actor_ref().clone(), NonZeroUsize::MIN, after));

  buncher.tell(BuncherCommand::Add("one".to_owned()));
  batches.expect_no_message_within(before_deadline);
  buncher.tell(BuncherCommand::Add("two".to_owned()));
  batches.expect_no_message_within(before_deadline);
  batches.expect_message_within(WAIT_LIMIT, vec!["one".to_owned(), "two".to_owned()]);

  buncher.tell(BuncherCommand::Add("three".to_owned()));
  batches.expect_no_message_within(before_deadline);
  batches.expect_message_within(WAIT_LIMIT, vec!["three".to_owned()]);
  kit.shutdown_test_kit();
}

#[test]
fn buncher_flushes_a_full_batch_before_its_deadline() {
  let mut kit = quiet_kit("BuncherFull");
  let batches = kit.create_test_probe::<Vec<String>>();
  let after = kit.test_kit_settings().dilated(Duration::from_secs(10));
  let max_size = NonZeroUsize::new(3).expect("nonzero batch size");
  let buncher = kit.spawn(buncher(batches.actor_ref().clone(), max_size, after));

  for item in ["one", "two", "three"] {
    buncher.tell(BuncherCommand::Add(item.to_owned()));
  }
  batches.expect_message_within(WAIT_LIMIT, vec!["one".to_owned(), "two".to_owned(), "three".to_owned()]);

  kit.shutdown_test_kit();
}

#[test]
fn tail_chopping_tries_the_backup_when_the_primary_is_silent() {
  let mut kit = quiet_kit("TailChoppingBackup");
  let primary = kit.create_test_probe::<Lookup>();
  let backup = kit.create_test_probe::<Lookup>();
  let outcomes = kit.create_test_probe::<Outcome>();
  let settings = kit.test_kit_settings();
  let actor = kit.spawn(tail_chopping(
    primary.actor_ref().clone(),
    backup.actor_ref().clone(),
    settings.dilated(Duration::from_millis(80)),
    settings.dilated(Duration::from_secs(2)),
    outcomes.actor_ref().clone(),
  ));

  primary.receive_message();
  let request = backup.receive_message_within(WAIT_LIMIT);
  request.reply_to.tell("backup result");
  outcomes.expect_message(Outcome::Found("backup result"));
  outcomes.expect_terminated(&actor);
  kit.shutdown_test_kit();
}

#[test]
fn tail_chopping_times_out_when_both_targets_are_silent() {
  let mut kit = quiet_kit("TailChoppingTimeout");
  let primary = kit.create_test_probe::<Lookup>();
  let backup = kit.create_test_probe::<Lookup>();
  let outcomes = kit.create_test_probe::<Outcome>();
  let settings = kit.test_kit_settings();
  let actor = kit.spawn(tail_chopping(
    primary.actor_ref().clone(),
    backup.actor_ref().clone(),
    settings.dilated(Duration::from_millis(80)),
    settings.dilated(Duration::from_millis(100)),
    outcomes.actor_ref().clone(),
  ));

  primary.receive_message();
  backup.receive_message();
  outcomes.expect_message(Outcome::TimedOut);
  outcomes.expect_terminated(&actor);
  kit.shutdown_test_kit();
}

#[test]
fn tail_chopping_stops_after_the_primary_replies() {
  let mut kit = quiet_kit("TailChoppingPrimary");
  let primary = kit.spawn(Behaviors::receive_message(|Lookup { reply_to }| {
    reply_to.tell("primary result");
    Behaviors::same()
  }));
  let backup = kit.create_test_probe::<Lookup>();
  let outcomes = kit.create_test_probe::<Outcome>();
  let settings = kit.test_kit_settings();
  let after = settings.dilated(Duration::from_millis(500));
  let actor = kit.spawn(tail_chopping(
    primary,
    backup.actor_ref().clone(),
    after,
    settings.dilated(Duration::from_secs(1)),
    outcomes.actor_ref().clone(),
  ));

  outcomes.expect_message(Outcome::Found("primary result"));
  outcomes.expect_terminated(&actor);
  backup.expect_no_message_within(after);
  kit.shutdown_test_kit();
}

#[test]
fn rate_limiter_releases_waiters_on_separate_refills_in_order() {
  let mut kit = quiet_kit("TypedRateLimiter");
  let permits = kit.create_test_probe::<Permit>();
  let interval = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let actor = kit.spawn(rate_limiter(interval));

  for id in 1..=4 {
    actor.tell(LimiterCommand::Acquire(Request { id, reply_to: permits.actor_ref().clone() }));
  }
  permits.expect_message(Permit::Granted(1));
  permits.expect_message(Permit::QueueFull(4));
  permits.expect_message_within(WAIT_LIMIT, Permit::Granted(2));
  permits.expect_message_within(WAIT_LIMIT, Permit::Granted(3));

  kit.shutdown_test_kit();
}
