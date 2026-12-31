// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the typed IoT tutorial (`typed_iot_tutorial.rs`).
//!
//! Mirrors Pekko v2.0.0 `DeviceSpec`, `DeviceGroupSpec`, `DeviceManagerSpec`,
//! and `DeviceGroupQuerySpec` using `BehaviorTestKit` and `ActorTestKit`.

use std::{
  collections::{BTreeMap, BTreeSet},
  path::PathBuf,
  process::Command,
  sync::Arc,
  time::Duration,
};

use fraktor_actor_typed_kernel::behavior::{Behaviors, Signal};
use fraktor_examples::typed_iot_tutorial::{
  device::{Device, DeviceCommand, RespondTemperature, TemperatureRecorded},
  device_coordinator::{
    DeviceCoordinator, DeviceManagerCommand, DeviceRegistered, ReplyDeviceList, RespondAllTemperatures,
    TemperatureReading,
  },
  device_group::{DeviceGroup, DeviceGroupCommand},
  device_group_query::{DeviceGroupQuery, DeviceGroupQueryCommand},
  IotSupervisor,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{effect::Effect, BehaviorTestKit, TestInbox},
  ManualTime,
};

#[test]
fn behavior_test_kit_verifies_iot_supervisor_lifecycle() {
  let mut kit = BehaviorTestKit::new(IotSupervisor::behavior(Arc::default()));
  assert!(kit.is_alive());
  assert_eq!(kit.log_entries().len(), 1);
  assert_eq!(kit.log_entries()[0].message(), "IoT Application started");

  kit.signal(&Signal::PostStop);
  assert_eq!(kit.log_entries().len(), 2);
  assert_eq!(kit.log_entries()[1].message(), "IoT Application stopped");
}

#[test]
fn behavior_test_kit_verifies_device_read_record_and_passivate() {
  let mut kit = BehaviorTestKit::new(Device::behavior("group", "device"));
  let read_inbox = TestInbox::<RespondTemperature>::new();
  let record_inbox = TestInbox::<TemperatureRecorded>::new();

  kit.run(DeviceCommand::ReadTemperature { request_id: 1, reply_to: read_inbox.actor_ref().clone() });
  read_inbox.expect_message(RespondTemperature { request_id: 1, device_id: String::from("device"), value: None });

  kit.run(DeviceCommand::RecordTemperature { request_id: 2, value: 24.0, reply_to: record_inbox.actor_ref().clone() });
  record_inbox.expect_message(TemperatureRecorded { request_id: 2 });

  kit.run(DeviceCommand::ReadTemperature { request_id: 3, reply_to: read_inbox.actor_ref().clone() });
  read_inbox.expect_message(RespondTemperature { request_id: 3, device_id: String::from("device"), value: Some(24.0) });

  kit.run(DeviceCommand::Passivate);
  assert!(!kit.is_alive());
}

#[test]
fn behavior_test_kit_verifies_device_group_spawn_and_watch_effects() {
  let mut kit = BehaviorTestKit::new(DeviceGroup::behavior("group-a"));
  let reply_inbox = TestInbox::<DeviceRegistered>::new();

  kit.run(DeviceGroupCommand::RequestTrackDevice {
    group_id: String::from("wrong-group"),
    device_id: String::from("device-1"),
    reply_to: reply_inbox.actor_ref().clone(),
  });
  assert!(!kit.has_effects());
  assert!(!reply_inbox.has_messages());

  kit.run(DeviceGroupCommand::RequestTrackDevice {
    group_id: String::from("group-a"),
    device_id: String::from("device-1"),
    reply_to: reply_inbox.actor_ref().clone(),
  });
  let spawned_name = kit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(spawned_name, "device-device-1");
  let watched_id = kit.expect_effect_matching(|effect| match effect {
    | Effect::WatchedWith(_, DeviceGroupCommand::DeviceTerminated { device_id }) => Some(device_id.clone()),
    | _ => None,
  });
  assert_eq!(watched_id, "device-1");
  assert!(reply_inbox.has_messages());
}

#[test]
fn behavior_test_kit_verifies_device_group_ignores_requests_for_other_groups() {
  let mut kit = BehaviorTestKit::new(DeviceGroup::behavior("group-a"));
  kit.clear_log();
  let reply_inbox = TestInbox::<DeviceRegistered>::new();
  let list_inbox = TestInbox::<ReplyDeviceList>::new();
  let all_inbox = TestInbox::<RespondAllTemperatures>::new();

  kit.run(DeviceGroupCommand::RequestTrackDevice {
    group_id: String::from("group-b"),
    device_id: String::from("device-1"),
    reply_to: reply_inbox.actor_ref().clone(),
  });
  assert_eq!(
    kit.log_entries().last().map(|entry| entry.message().to_owned()),
    Some(String::from("Ignoring TrackDevice request for group-b. This actor is responsible for group-a."))
  );
  kit.run(DeviceGroupCommand::RequestDeviceList {
    request_id: 1,
    group_id: String::from("group-b"),
    reply_to: list_inbox.actor_ref().clone(),
  });
  kit.run(DeviceGroupCommand::RequestAllTemperatures {
    request_id: 2,
    group_id: String::from("group-b"),
    reply_to: all_inbox.actor_ref().clone(),
  });

  assert!(!kit.has_effects());
  assert!(!reply_inbox.has_messages());
  assert!(!list_inbox.has_messages());
  assert!(!all_inbox.has_messages());
  assert!(kit.is_alive());
}

#[test]
fn behavior_test_kit_verifies_query_over_no_devices_answers_when_the_timer_fires() {
  let requester = TestInbox::<RespondAllTemperatures>::new();
  let mut kit = BehaviorTestKit::new(DeviceGroupQuery::behavior(
    BTreeMap::new(),
    5,
    requester.actor_ref().clone(),
    Duration::from_secs(3),
  ));
  assert!(!requester.has_messages());
  assert!(kit.is_alive());

  kit.run(DeviceGroupQueryCommand::CollectionTimeout);
  requester.expect_message(RespondAllTemperatures { request_id: 5, temperatures: BTreeMap::new() });
  assert!(!kit.is_alive());
}

#[test]
fn behavior_test_kit_verifies_query_keeps_reading_of_device_that_stops_after_answering() {
  let requester = TestInbox::<RespondAllTemperatures>::new();
  let device1 = TestInbox::<DeviceCommand>::new();
  let device2 = TestInbox::<DeviceCommand>::new();
  let devices = BTreeMap::from([
    (String::from("device1"), device1.actor_ref().clone()),
    (String::from("device2"), device2.actor_ref().clone()),
  ]);
  let mut kit =
    BehaviorTestKit::new(DeviceGroupQuery::behavior(devices, 1, requester.actor_ref().clone(), Duration::from_secs(3)));

  kit.run(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device2"),
    value: Some(2.0),
  }));
  kit.run(DeviceGroupQueryCommand::DeviceTerminated { device_id: String::from("device2") });
  assert!(!requester.has_messages());

  kit.run(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device1"),
    value: Some(1.0),
  }));
  requester.expect_message(RespondAllTemperatures {
    request_id: 1,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::Temperature(1.0)),
      (String::from("device2"), TemperatureReading::Temperature(2.0)),
    ]),
  });
  assert!(!kit.is_alive());
}

#[test]
fn device_group_collects_temperatures_from_all_active_devices() {
  let mut kit = ActorTestKit::new("device-group-collect");
  let registered_probe = kit.create_test_probe::<DeviceRegistered>();
  let record_probe = kit.create_test_probe::<TemperatureRecorded>();
  let all_probe = kit.create_test_probe::<RespondAllTemperatures>();
  let group_actor = kit.spawn(DeviceGroup::behavior("group"));

  let mut devices = Vec::new();
  for device_id in ["device1", "device2", "device3"] {
    group_actor.tell(DeviceGroupCommand::RequestTrackDevice {
      group_id: String::from("group"),
      device_id: String::from(device_id),
      reply_to: registered_probe.actor_ref().clone(),
    });
    devices.push(registered_probe.receive_message().device);
  }
  devices[0].tell(DeviceCommand::RecordTemperature {
    request_id: 0,
    value: 1.0,
    reply_to: record_probe.actor_ref().clone(),
  });
  record_probe.expect_message(TemperatureRecorded { request_id: 0 });
  devices[1].tell(DeviceCommand::RecordTemperature {
    request_id: 1,
    value: 2.0,
    reply_to: record_probe.actor_ref().clone(),
  });
  record_probe.expect_message(TemperatureRecorded { request_id: 1 });

  group_actor.tell(DeviceGroupCommand::RequestAllTemperatures {
    request_id: 0,
    group_id: String::from("group"),
    reply_to: all_probe.actor_ref().clone(),
  });
  all_probe.expect_message(RespondAllTemperatures {
    request_id: 0,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::Temperature(1.0)),
      (String::from("device2"), TemperatureReading::Temperature(2.0)),
      (String::from("device3"), TemperatureReading::TemperatureNotAvailable),
    ]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_replies_with_empty_reading_if_no_temperature_is_known() {
  let mut kit = ActorTestKit::new("device-empty");
  let probe = kit.create_test_probe::<RespondTemperature>();
  let device_actor = kit.spawn(Device::behavior("group", "device"));

  device_actor.tell(DeviceCommand::ReadTemperature { request_id: 42, reply_to: probe.actor_ref().clone() });
  let response = probe.receive_message();
  assert_eq!(response.request_id, 42);
  assert_eq!(response.value, None);

  kit.shutdown_test_kit();
}

#[test]
fn device_replies_with_latest_temperature_reading() {
  let mut kit = ActorTestKit::new("device-write-read");
  let record_probe = kit.create_test_probe::<TemperatureRecorded>();
  let read_probe = kit.create_test_probe::<RespondTemperature>();
  let device_actor = kit.spawn(Device::behavior("group", "device"));

  device_actor.tell(DeviceCommand::RecordTemperature {
    request_id: 1,
    value: 24.0,
    reply_to: record_probe.actor_ref().clone(),
  });
  record_probe.expect_message(TemperatureRecorded { request_id: 1 });

  device_actor.tell(DeviceCommand::ReadTemperature { request_id: 2, reply_to: read_probe.actor_ref().clone() });
  assert_eq!(
    read_probe.receive_message(),
    RespondTemperature { request_id: 2, device_id: String::from("device"), value: Some(24.0) }
  );

  device_actor.tell(DeviceCommand::RecordTemperature {
    request_id: 3,
    value: 55.0,
    reply_to: record_probe.actor_ref().clone(),
  });
  record_probe.expect_message(TemperatureRecorded { request_id: 3 });

  device_actor.tell(DeviceCommand::ReadTemperature { request_id: 4, reply_to: read_probe.actor_ref().clone() });
  assert_eq!(
    read_probe.receive_message(),
    RespondTemperature { request_id: 4, device_id: String::from("device"), value: Some(55.0) }
  );

  kit.shutdown_test_kit();
}

#[test]
fn device_group_registers_lists_and_removes_passivated_devices() {
  let mut kit = ActorTestKit::new("device-group-spec");
  let registered_probe = kit.create_test_probe::<DeviceRegistered>();
  let list_probe = kit.create_test_probe::<ReplyDeviceList>();
  let group_actor = kit.spawn(DeviceGroup::behavior("group"));

  group_actor.tell(DeviceGroupCommand::RequestTrackDevice {
    group_id: String::from("group"),
    device_id: String::from("device1"),
    reply_to: registered_probe.actor_ref().clone(),
  });
  let dev1 = registered_probe.receive_message().device;

  group_actor.tell(DeviceGroupCommand::RequestTrackDevice {
    group_id: String::from("group"),
    device_id: String::from("device2"),
    reply_to: registered_probe.actor_ref().clone(),
  });
  let dev2 = registered_probe.receive_message().device;
  assert_ne!(dev1, dev2);

  group_actor.tell(DeviceGroupCommand::RequestTrackDevice {
    group_id: String::from("group"),
    device_id: String::from("device1"),
    reply_to: registered_probe.actor_ref().clone(),
  });
  assert_eq!(registered_probe.receive_message().device, dev1);

  group_actor.tell(DeviceGroupCommand::RequestDeviceList {
    request_id: 0,
    group_id: String::from("group"),
    reply_to: list_probe.actor_ref().clone(),
  });
  list_probe.expect_message(ReplyDeviceList {
    request_id: 0,
    ids: BTreeSet::from([String::from("device1"), String::from("device2")]),
  });

  dev1.tell(DeviceCommand::Passivate);
  registered_probe.expect_terminated(&dev1);

  // The group may see its own `DeviceTerminated` after the probe's, so the list
  // request is retried until the group has dropped `device1`.
  registered_probe.await_assert_default(|| {
    group_actor.tell(DeviceGroupCommand::RequestDeviceList {
      request_id: 1,
      group_id: String::from("group"),
      reply_to: list_probe.actor_ref().clone(),
    });
    list_probe.expect_message(ReplyDeviceList { request_id: 1, ids: BTreeSet::from([String::from("device2")]) });
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_manager_routes_registration_and_queries_across_groups() {
  let mut kit = ActorTestKit::new("device-manager-spec");
  let registered_probe = kit.create_test_probe::<DeviceRegistered>();
  let list_probe = kit.create_test_probe::<ReplyDeviceList>();
  let record_probe = kit.create_test_probe::<TemperatureRecorded>();
  let all_probe = kit.create_test_probe::<RespondAllTemperatures>();
  let manager = kit.spawn(DeviceCoordinator::behavior());

  manager.tell(DeviceManagerCommand::RequestDeviceList {
    request_id: 1,
    group_id: String::from("missing"),
    reply_to: list_probe.actor_ref().clone(),
  });
  list_probe.expect_message(ReplyDeviceList { request_id: 1, ids: BTreeSet::new() });

  manager.tell(DeviceManagerCommand::RequestAllTemperatures {
    request_id: 9,
    group_id: String::from("missing"),
    reply_to: all_probe.actor_ref().clone(),
  });
  all_probe.expect_message(RespondAllTemperatures { request_id: 9, temperatures: BTreeMap::new() });

  manager.tell(DeviceManagerCommand::RequestTrackDevice {
    group_id: String::from("g1"),
    device_id: String::from("d1"),
    reply_to: registered_probe.actor_ref().clone(),
  });
  let d1 = registered_probe.receive_message().device;
  d1.tell(DeviceCommand::RecordTemperature { request_id: 2, value: 19.5, reply_to: record_probe.actor_ref().clone() });
  record_probe.expect_message(TemperatureRecorded { request_id: 2 });

  manager.tell(DeviceManagerCommand::RequestAllTemperatures {
    request_id: 3,
    group_id: String::from("g1"),
    reply_to: all_probe.actor_ref().clone(),
  });
  all_probe.expect_message(RespondAllTemperatures {
    request_id: 3,
    temperatures: BTreeMap::from([(String::from("d1"), TemperatureReading::Temperature(19.5))]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_group_query_returns_temperature_value_for_working_devices() {
  let mut kit = ActorTestKit::new("query-normal");
  let requester = kit.create_test_probe::<RespondAllTemperatures>();
  let device1 = kit.create_test_probe::<DeviceCommand>();
  let device2 = kit.create_test_probe::<DeviceCommand>();

  let devices = BTreeMap::from([
    (String::from("device1"), device1.actor_ref().clone()),
    (String::from("device2"), device2.actor_ref().clone()),
  ]);
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let query_actor = kit.spawn(DeviceGroupQuery::behavior(devices, 1, requester.actor_ref().clone(), timeout));

  assert!(matches!(device1.receive_message(), DeviceCommand::ReadTemperature { .. }));
  assert!(matches!(device2.receive_message(), DeviceCommand::ReadTemperature { .. }));

  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device1"),
    value: Some(1.0),
  }));
  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device2"),
    value: Some(2.0),
  }));

  requester.expect_message(RespondAllTemperatures {
    request_id: 1,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::Temperature(1.0)),
      (String::from("device2"), TemperatureReading::Temperature(2.0)),
    ]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_group_query_returns_temperature_not_available_for_devices_with_no_readings() {
  let mut kit = ActorTestKit::new("query-no-reading");
  let requester = kit.create_test_probe::<RespondAllTemperatures>();
  let device1 = kit.create_test_probe::<DeviceCommand>();
  let device2 = kit.create_test_probe::<DeviceCommand>();

  let devices = BTreeMap::from([
    (String::from("device1"), device1.actor_ref().clone()),
    (String::from("device2"), device2.actor_ref().clone()),
  ]);
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let query_actor = kit.spawn(DeviceGroupQuery::behavior(devices, 1, requester.actor_ref().clone(), timeout));

  assert!(matches!(device1.receive_message(), DeviceCommand::ReadTemperature { .. }));
  assert!(matches!(device2.receive_message(), DeviceCommand::ReadTemperature { .. }));

  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device1"),
    value: None,
  }));
  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device2"),
    value: Some(2.0),
  }));

  requester.expect_message(RespondAllTemperatures {
    request_id: 1,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::TemperatureNotAvailable),
      (String::from("device2"), TemperatureReading::Temperature(2.0)),
    ]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_group_query_returns_device_not_available_if_device_stops_before_answering() {
  let mut kit = ActorTestKit::new("query-stopped");
  let requester = kit.create_test_probe::<RespondAllTemperatures>();
  let device1 = kit.create_test_probe::<DeviceCommand>();
  let device2 = kit.create_test_probe::<DeviceCommand>();

  let devices = BTreeMap::from([
    (String::from("device1"), device1.actor_ref().clone()),
    (String::from("device2"), device2.actor_ref().clone()),
  ]);
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let query_actor = kit.spawn(DeviceGroupQuery::behavior(devices, 1, requester.actor_ref().clone(), timeout));

  assert!(matches!(device1.receive_message(), DeviceCommand::ReadTemperature { .. }));
  assert!(matches!(device2.receive_message(), DeviceCommand::ReadTemperature { .. }));

  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device1"),
    value: Some(2.0),
  }));
  device2.stop();

  requester.expect_message(RespondAllTemperatures {
    request_id: 1,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::Temperature(2.0)),
      (String::from("device2"), TemperatureReading::DeviceNotAvailable),
    ]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_group_query_returns_temperature_reading_even_if_device_stops_after_answering() {
  let mut kit = ActorTestKit::new("query-stopped-later");
  let requester = kit.create_test_probe::<RespondAllTemperatures>();
  let device1 = kit.create_test_probe::<DeviceCommand>();
  let device2 = kit.create_test_probe::<DeviceCommand>();

  let devices = BTreeMap::from([
    (String::from("device1"), device1.actor_ref().clone()),
    (String::from("device2"), device2.actor_ref().clone()),
  ]);
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let query_actor = kit.spawn(DeviceGroupQuery::behavior(devices, 1, requester.actor_ref().clone(), timeout));

  assert!(matches!(device1.receive_message(), DeviceCommand::ReadTemperature { .. }));
  assert!(matches!(device2.receive_message(), DeviceCommand::ReadTemperature { .. }));

  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device1"),
    value: Some(1.0),
  }));
  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device2"),
    value: Some(2.0),
  }));
  device2.stop();

  requester.expect_message(RespondAllTemperatures {
    request_id: 1,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::Temperature(1.0)),
      (String::from("device2"), TemperatureReading::Temperature(2.0)),
    ]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_group_query_returns_device_timed_out_if_device_does_not_answer_in_time() {
  let mut kit = ActorTestKit::new("query-timeout");
  let requester = kit.create_test_probe::<RespondAllTemperatures>();
  let device1 = kit.create_test_probe::<DeviceCommand>();
  let device2 = kit.create_test_probe::<DeviceCommand>();

  let devices = BTreeMap::from([
    (String::from("device1"), device1.actor_ref().clone()),
    (String::from("device2"), device2.actor_ref().clone()),
  ]);
  let timeout = kit.test_kit_settings().dilated(Duration::from_millis(200));
  let query_actor = kit.spawn(DeviceGroupQuery::behavior(devices, 1, requester.actor_ref().clone(), timeout));

  assert!(matches!(device1.receive_message(), DeviceCommand::ReadTemperature { .. }));
  assert!(matches!(device2.receive_message(), DeviceCommand::ReadTemperature { .. }));

  query_actor.tell(DeviceGroupQueryCommand::WrappedRespondTemperature(RespondTemperature {
    request_id: 0,
    device_id: String::from("device1"),
    value: Some(1.0),
  }));

  requester.expect_message(RespondAllTemperatures {
    request_id: 1,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::Temperature(1.0)),
      (String::from("device2"), TemperatureReading::DeviceTimedOut),
    ]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn device_group_query_times_out_only_the_silent_device_when_the_manual_clock_moves() {
  let mut kit = ActorTestKit::with_setup("query-manual-time", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let requester = kit.create_test_probe::<RespondAllTemperatures>();
  let record_probe = kit.create_test_probe::<TemperatureRecorded>();
  let recorded = kit.spawn(Device::behavior("group", "device1"));
  let unread = kit.spawn(Device::behavior("group", "device2"));
  let stopping = kit.spawn(Behaviors::receive_message(|_: DeviceCommand| Behaviors::stopped()));
  let silent = kit.spawn(Behaviors::ignore::<DeviceCommand>());
  recorded.tell(DeviceCommand::RecordTemperature {
    request_id: 0,
    value: 24.5,
    reply_to: record_probe.actor_ref().clone(),
  });
  record_probe.expect_message(TemperatureRecorded { request_id: 0 });

  let devices = BTreeMap::from([
    (String::from("device1"), recorded),
    (String::from("device2"), unread),
    (String::from("device3"), stopping),
    (String::from("device4"), silent),
  ]);
  let timeout = Duration::from_millis(50);
  let before_timeout = timeout - Duration::from_millis(1);
  drop(kit.spawn(DeviceGroupQuery::behavior(devices, 1, requester.actor_ref().clone(), timeout)));

  manual_time.time_passes(before_timeout);
  kit.system_mut().run_until_idle();
  requester.expect_no_message_within(Duration::ZERO);

  manual_time.time_passes(timeout - before_timeout);
  requester.expect_message(RespondAllTemperatures {
    request_id: 1,
    temperatures: BTreeMap::from([
      (String::from("device1"), TemperatureReading::Temperature(24.5)),
      (String::from("device2"), TemperatureReading::TemperatureNotAvailable),
      (String::from("device3"), TemperatureReading::DeviceNotAvailable),
      (String::from("device4"), TemperatureReading::DeviceTimedOut),
    ]),
  });

  kit.shutdown_test_kit();
}

#[test]
fn tutorial_binary_output_is_deterministic_across_invocations() {
  let workspace_root =
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).parent().expect("examples crate sits under workspace root").to_path_buf();
  let run_once = || {
    let output = Command::new(env!("CARGO"))
      .current_dir(&workspace_root)
      .args(["run", "--quiet", "--locked", "-p", "fraktor-examples", "--example", "typed_iot_tutorial"])
      .output()
      .expect("failed to execute typed_iot_tutorial");
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    output.stdout
  };
  assert_eq!(run_once(), run_once(), "typed_iot_tutorial output must be completely deterministic");
}
