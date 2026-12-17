// SPDX-License-Identifier: Apache-2.0

//! `FraktorSpec` and `TestProbe` integration tests for `classic_iot_tutorial`.

use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_examples::classic_iot_tutorial::{DeviceMessage, IotActors, ManagerMessage, TemperatureReading};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};

fn probe_for(spec: &mut FraktorSpec) -> TestProbe {
  let settings = spec.test_kit_settings();
  TestProbe::with_settings(spec.system_mut(), settings)
}

#[test]
fn device_records_reads_ignores_wrong_registration_and_passivates() {
  let mut spec = FraktorSpec::new("ClassicIotDeviceTest");
  let device = spec.system_mut().actor_of(IotActors::device_props("group", "device"));
  let mut probe = probe_for(&mut spec);
  probe.watch(&device);

  probe.send(&device, DeviceMessage::ReadTemperature { request_id: 1 });
  assert_eq!(
    probe.expect_msg_type::<DeviceMessage>(),
    DeviceMessage::RespondTemperature { request_id: 1, value: None }
  );
  probe.send(&device, DeviceMessage::RecordTemperature { request_id: 2, value: 24.0 });
  assert_eq!(probe.expect_msg_type::<DeviceMessage>(), DeviceMessage::TemperatureRecorded { request_id: 2 });
  probe.send(&device, DeviceMessage::ReadTemperature { request_id: 3 });
  assert_eq!(
    probe.expect_msg_type::<DeviceMessage>(),
    DeviceMessage::RespondTemperature { request_id: 3, value: Some(24.0) }
  );

  probe.send(&device, ManagerMessage::RequestTrackDevice { group_id: "wrong".into(), device_id: "device".into() });
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  probe.send(&device, DeviceMessage::Passivate);
  assert_eq!(probe.expect_msg_terminated_within(Duration::from_secs(3)).target(), &device);
}

#[test]
fn device_group_and_coordinator_track_devices_and_reject_mismatches() {
  let mut spec = FraktorSpec::new("ClassicIotGroupAndCoordinatorTest");
  let group = spec.system_mut().actor_of(IotActors::device_group_props("group-a"));
  let coordinator = spec.system_mut().actor_of(IotActors::device_coordinator_props());
  let mut probe = probe_for(&mut spec);

  probe.send(&group, ManagerMessage::RequestTrackDevice { group_id: "wrong".into(), device_id: "d1".into() });
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));

  probe.send(&coordinator, ManagerMessage::RequestDeviceList { request_id: 7, group_id: "missing".into() });
  assert_eq!(
    probe.expect_msg_type::<ManagerMessage>(),
    ManagerMessage::ReplyDeviceList { request_id: 7, ids: BTreeSet::new() }
  );
  probe.send(&coordinator, ManagerMessage::RequestAllTemperatures { request_id: 8, group_id: "missing".into() });
  assert_eq!(
    probe.expect_msg_type::<ManagerMessage>(),
    ManagerMessage::RespondAllTemperatures { request_id: 8, temperatures: BTreeMap::new() }
  );

  probe.send(&coordinator, ManagerMessage::RequestTrackDevice { group_id: "g1".into(), device_id: "d1".into() });
  let ManagerMessage::DeviceRegistered { device: d1 } = probe.expect_msg_type::<ManagerMessage>() else {
    panic!("expected DeviceRegistered");
  };
  probe.send(&coordinator, ManagerMessage::RequestTrackDevice { group_id: "g1".into(), device_id: "d2".into() });
  assert!(matches!(probe.expect_msg_type::<ManagerMessage>(), ManagerMessage::DeviceRegistered { .. }));

  probe.send(&d1, DeviceMessage::RecordTemperature { request_id: 9, value: 19.5 });
  assert_eq!(probe.expect_msg_type::<DeviceMessage>(), DeviceMessage::TemperatureRecorded { request_id: 9 });
  probe.send(&coordinator, ManagerMessage::RequestAllTemperatures { request_id: 10, group_id: "g1".into() });
  assert_eq!(
    probe.expect_msg_type::<ManagerMessage>(),
    ManagerMessage::RespondAllTemperatures {
      request_id: 10,
      temperatures: BTreeMap::from([
        ("d1".into(), TemperatureReading::Temperature(19.5)),
        ("d2".into(), TemperatureReading::TemperatureNotAvailable),
      ]),
    }
  );

  probe.watch(&d1);
  probe.send(&d1, DeviceMessage::Passivate);
  assert_eq!(probe.expect_msg_terminated_within(Duration::from_secs(3)).target(), &d1);
  probe.send(&coordinator, ManagerMessage::RequestDeviceList { request_id: 11, group_id: "g1".into() });
  assert_eq!(
    probe.expect_msg_type::<ManagerMessage>(),
    ManagerMessage::ReplyDeviceList { request_id: 11, ids: BTreeSet::from(["d2".into()]) }
  );
}

#[test]
fn device_group_query_reports_temperature_missing_stopped_and_timeout() {
  let mut spec = FraktorSpec::new("ClassicIotGroupQueryTest");
  let mut requester = probe_for(&mut spec);
  let mut d1_probe = probe_for(&mut spec);
  let mut d2_probe = probe_for(&mut spec);
  let stopped = spec.system_mut().actor_of(IotActors::stop_on_read_props());
  let silent = spec.system_mut().actor_of(IotActors::silent_device_props());
  let devices = HashMap::from([
    (d1_probe.ref_handle(), "d1".into()),
    (d2_probe.ref_handle(), "d2".into()),
    (stopped, "d3".into()),
    (silent, "d4".into()),
  ]);

  let timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(80));
  let query =
    spec.system_mut().actor_of(IotActors::device_group_query_props(devices, 99, requester.ref_handle(), timeout));
  requester.watch(&query);

  assert_eq!(d1_probe.expect_msg_type::<DeviceMessage>(), DeviceMessage::ReadTemperature { request_id: 0 });
  assert_eq!(d2_probe.expect_msg_type::<DeviceMessage>(), DeviceMessage::ReadTemperature { request_id: 0 });
  d1_probe.send(&query, DeviceMessage::RespondTemperature { request_id: 0, value: Some(21.0) });
  d2_probe.send(&query, DeviceMessage::RespondTemperature { request_id: 0, value: None });

  assert_eq!(
    requester.expect_msg_type::<ManagerMessage>(),
    ManagerMessage::RespondAllTemperatures {
      request_id: 99,
      temperatures: BTreeMap::from([
        ("d1".into(), TemperatureReading::Temperature(21.0)),
        ("d2".into(), TemperatureReading::TemperatureNotAvailable),
        ("d3".into(), TemperatureReading::DeviceNotAvailable),
        ("d4".into(), TemperatureReading::DeviceTimedOut),
      ]),
    }
  );
  assert_eq!(requester.expect_msg_terminated_within(Duration::from_secs(3)).target(), &query);

  let empty_timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(120));
  let empty = spec.system_mut().actor_of(IotActors::device_group_query_props(
    HashMap::new(),
    100,
    requester.ref_handle(),
    empty_timeout,
  ));
  requester.watch(&empty);
  requester.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(30)));
  assert_eq!(
    requester.expect_msg_type::<ManagerMessage>(),
    ManagerMessage::RespondAllTemperatures { request_id: 100, temperatures: BTreeMap::new() }
  );
  assert_eq!(requester.expect_msg_terminated_within(Duration::from_secs(3)).target(), &empty);
}

#[test]
fn start_stop_hierarchy_logs_lifecycle_order() {
  let mut spec = FraktorSpec::new("ClassicIotLifecycleTest");
  let log = Arc::new(Mutex::new(Vec::new()));
  let first = spec.system_mut().actor_of(IotActors::start_stop_props(Arc::clone(&log)));
  let mut watcher = probe_for(&mut spec);
  watcher.watch(&first);

  watcher.send(&first, "stop");
  assert_eq!(watcher.expect_msg_terminated_within(Duration::from_secs(3)).target(), &first);
  assert_eq!(
    log.lock().expect("log lock").as_slice(),
    &["first started", "second started", "second stopped", "first stopped"]
  );
}
