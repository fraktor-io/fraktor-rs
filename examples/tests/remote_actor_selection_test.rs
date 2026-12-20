// SPDX-License-Identifier: Apache-2.0

//! Integration tests for remote `ActorSelection` lane routing and `Identify` / `ActorIdentity`
//! resolution.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem, logging::LogLevel, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, ActorIdentity, Identify, LoggingSettings, Props,
  },
  message::Message,
};
use fraktor_remote_kernel::kernel::queue_distribution::{
  ActorSelectionQueueDistributor, SelectionEnvelope, SelectionPathElement,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct EchoGreeter;

impl Actor for EchoGreeter {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      ctx.sender().tell(format!("echo:{text}"), ctx.self_ref());
    }
    Ok(())
  }
}

#[test]
fn selection_envelope_round_trip_and_lane_routing_are_deterministic() {
  let elements =
    vec![SelectionPathElement::ChildName("user".into()), SelectionPathElement::ChildName("greeter".into())];
  let envelope = SelectionEnvelope::from_elements(elements.clone());
  let bytes = envelope.encode_protobuf();

  let hash_from_env = ActorSelectionQueueDistributor::path_hash_from_envelope(&envelope);
  let hash_from_bytes = ActorSelectionQueueDistributor::path_hash_from_bytes(&bytes);
  assert_eq!(hash_from_bytes, Some(hash_from_env));

  let lane_first = ActorSelectionQueueDistributor::outbound_queue_index(&elements, 3);
  let lane_second = ActorSelectionQueueDistributor::outbound_queue_index(&elements, 3);
  assert_eq!(lane_first, lane_second, "same target path must stay on one outbound lane");
  assert!((ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX
    ..ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX + 3)
    .contains(&lane_first));
}

#[test]
fn identify_resolves_existing_actor_and_reports_none_for_missing_path() {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("remote-selection-test", Arc::new(ChannelBoundary::new()), setup);
  system.set_clock(Arc::new(SystemClock::new()));
  system.attach_wait_driver();

  let _greeter = system.actor_of_named(Props::new(|| EchoGreeter), "greeter").expect("spawn greeter");
  system.run_until_idle();

  type IdentifyResults = Arc<Mutex<Vec<(u32, Option<String>)>>>;
  let results: IdentifyResults = Arc::default();
  let probe = system.function_ref("identify-probe", {
    let results = Arc::clone(&results);
    move |_, msg| {
      if let Some(identity) = msg.downcast_ref::<ActorIdentity>() {
        if let Some(&id) = identity.correlation_id().downcast_ref::<u32>() {
          let path = identity.actor_ref().map(|r| r.path().to_string_without_address());
          results.lock().expect("lock").push((id, path));
        }
      }
    }
  });

  system.actor_selection_from_string("/user/greeter").tell(Identify::new(1_u32), probe.clone());
  system.actor_selection_from_string("/user/missing").tell(Identify::new(2_u32), probe);
  system.run_until_idle();

  let observed = results.lock().expect("lock").clone();
  assert!(observed.contains(&(1, Some("/user/greeter".to_owned()))), "existing actor must resolve");
  assert!(observed.contains(&(2, None)), "missing actor must resolve to None");

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(timeout).expect("clean termination");
}
