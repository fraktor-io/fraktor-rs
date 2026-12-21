// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the typed receive-timeout example.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::typed_receive_timeout::{timeout_actor, TimeoutCommand, TimeoutEvent};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

#[test]
fn typed_receive_timeout_updates_resets_fires_and_stops_after_cancel() {
  let mut kit = quiet_kit("TypedReceiveTimeout");
  let settings = kit.test_kit_settings();
  let probe = kit.create_test_probe::<TimeoutEvent>();
  let initial = settings.dilated(Duration::from_millis(200));
  let updated = settings.dilated(Duration::from_millis(120));

  let actor = kit.spawn_named(timeout_actor(probe.actor_ref().clone(), initial, updated), "timeout-actor");
  probe.expect_message(TimeoutEvent::Setup(initial));

  actor.tell(TimeoutCommand::Hello);
  probe.expect_message(TimeoutEvent::ReceivedHello(updated));

  actor.tell(TimeoutCommand::Ping);
  probe.expect_message(TimeoutEvent::ReceivedPing);

  probe.expect_message(TimeoutEvent::IdleTimeoutFired);
  probe.expect_no_message_within(settings.dilated(Duration::from_millis(180)));

  kit.shutdown_test_kit();
}

#[test]
fn typed_receive_timeout_cancel_prevents_firing_and_discards_stale_timeout() {
  let mut kit = quiet_kit("TypedReceiveTimeoutCancel");
  let settings = kit.test_kit_settings();
  let probe = kit.create_test_probe::<TimeoutEvent>();
  let initial = settings.dilated(Duration::from_millis(100));
  let updated = settings.dilated(Duration::from_millis(200));

  let actor = kit.spawn_named(timeout_actor(probe.actor_ref().clone(), initial, updated), "timeout-cancel-actor");
  probe.expect_message(TimeoutEvent::Setup(initial));

  actor.tell(TimeoutCommand::Cancel);
  probe.expect_message(TimeoutEvent::TimeoutCancelled);

  let classic = actor.classic_ref().expect("local typed actor has classic ref");
  classic.tell(ReceiveTimeout::new(initial), classic.no_sender());

  probe.expect_no_message_within(settings.dilated(Duration::from_millis(160)));

  kit.shutdown_test_kit();
}
