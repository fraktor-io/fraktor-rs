// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the typed graceful-stop example.

use std::{
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::graceful_stop_with;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_typed_kernel::adapter::typed::TypedActorRefOps;
use fraktor_examples::typed_graceful_stop::{coordinator, stubborn_coordinator, CoordinatorCommand, JobReply};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

fn drive_until(kit: &mut ActorTestKit, limit: Duration, done: impl Fn(&ActorTestKit) -> bool) -> bool {
  let deadline = Instant::now() + limit;
  while Instant::now() < deadline {
    kit.system_mut().run_until_idle();
    if done(kit) {
      return true;
    }
    thread::yield_now();
  }
  false
}

#[test]
fn typed_graceful_stop_refuses_late_jobs_and_completes_after_worker_terminates() {
  let mut kit = quiet_kit("TypedGracefulStop");
  let settings = kit.test_kit_settings();
  let replies = kit.create_test_probe::<JobReply>();
  let coord = kit.spawn_named(coordinator(), "coordinator");
  let classic_coord = coord.to_classic().expect("local typed coordinator has classic ref");

  coord.tell(CoordinatorCommand::Job { reply_to: replies.actor_ref().clone() });
  replies.expect_no_message_within(settings.dilated(Duration::from_millis(50)));

  let timeout = settings.dilated(Duration::from_secs(5));
  let stopped = graceful_stop_with(&classic_coord, timeout, Message::new(CoordinatorCommand::Shutdown));
  coord.tell(CoordinatorCommand::Job { reply_to: replies.actor_ref().clone() });
  coord.tell(CoordinatorCommand::Job { reply_to: replies.actor_ref().clone() });

  assert!(drive_until(&mut kit, timeout, |_| stopped.is_completed()), "graceful stop should complete");
  assert!(
    matches!(stopped.try_await_result(Duration::ZERO), Ok(true)),
    "graceful stop should resolve to true once coordinator terminates"
  );
  replies.expect_message(JobReply::ServiceUnavailable);
  replies.expect_message(JobReply::ServiceUnavailable);
  replies.expect_terminated(&coord);
  assert!(kit.system().classic().is_actor_terminated(&classic_coord));

  kit.shutdown_test_kit();
}

#[test]
fn typed_graceful_stop_times_out_when_actor_ignores_shutdown() {
  let mut kit = quiet_kit("TypedGracefulStopTimeout");
  let settings = kit.test_kit_settings();
  let stubborn = kit.spawn_named(stubborn_coordinator(), "stubborn");
  let classic_stubborn = stubborn.to_classic().expect("local typed actor has classic ref");

  let short_timeout = settings.dilated(Duration::from_millis(50));
  let wait_limit = settings.dilated(Duration::from_secs(2));
  let stopped = graceful_stop_with(&classic_stubborn, short_timeout, Message::new(CoordinatorCommand::Shutdown));

  assert!(drive_until(&mut kit, wait_limit, |_| stopped.is_completed()), "timeout future should complete");
  assert!(
    matches!(stopped.try_await_result(Duration::ZERO), Err(AskError::AskTimedOut(_))),
    "stubborn actor must trigger AskTimedOut"
  );
  assert!(!kit.system().classic().is_actor_terminated(&classic_stubborn));

  kit.shutdown_test_kit();
}
