// SPDX-License-Identifier: Apache-2.0

//! Classic IoT tutorial example (Pekko v2.0.0 Tutorials 1 through 5).
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_iot_tutorial`

use std::{
  any::Any,
  collections::BTreeMap,
  io::{self, Write},
  mem,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_port::Clock;
use fraktor_examples::{
  classic_iot_tutorial::{DeviceMessage, IotActors, ManagerMessage, TemperatureReading},
  run_example,
};

const TIMEOUT: Duration = Duration::from_secs(5);
const TICK: Duration = Duration::from_millis(10);
type EventLog = Arc<Mutex<Vec<String>>>;

struct ManualClock(AtomicU64);
impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Acquire))
  }
}

fn quiet_system(name: &str) -> ActorSystem {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn terminate(mut system: ActorSystem) -> io::Result<()> {
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TIMEOUT).map_err(|e| io::Error::other(format!("{e:?}")))?;
  Ok(())
}

fn ask_typed<M: Any + Send + Sync + 'static, R: Clone + 'static>(
  system: &mut ActorSystem,
  target: &ActorRef,
  message: M,
) -> io::Result<R> {
  let ask = target.ask(message);
  system.run_until_idle();
  let reply = ask.try_await_result(TIMEOUT).map_err(|e| io::Error::other(format!("{e}")))?;
  reply.downcast_ref::<R>().cloned().ok_or_else(|| io::Error::other("unexpected reply type"))
}

fn write_readings(
  out: &mut dyn Write,
  label: &str,
  req: u64,
  temps: &BTreeMap<String, TemperatureReading>,
) -> io::Result<()> {
  let parts: Vec<String> = temps.iter().map(|(id, r)| format!("{id}={r}")).collect();
  writeln!(out, "  {label} (req={req}): {}", parts.join(", "))
}

fn drain_to(out: &mut dyn Write, log: &EventLog) -> io::Result<()> {
  for event in mem::take(&mut *log.lock().unwrap_or_else(PoisonError::into_inner)) {
    writeln!(out, "  {event}")?;
  }
  Ok(())
}

fn run_tutorials_1_and_2(out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "[tutorial-1] actor hierarchy and start/stop lifecycle")?;
  let log: EventLog = Arc::default();
  let mut system = quiet_system("iot-hierarchy");
  let first = system
    .actor_of_named(IotActors::print_my_actor_ref_props(Arc::clone(&log)), "first-actor")
    .map_err(|e| io::Error::other(format!("{e:?}")))?;
  log.lock().unwrap_or_else(PoisonError::into_inner).push(format!("First: {}", first.path()));
  first.tell("printit", first.no_sender());
  system.run_until_idle();
  let start_stop = system
    .actor_of_named(IotActors::start_stop_props(Arc::clone(&log)), "first")
    .map_err(|e| io::Error::other(format!("{e:?}")))?;
  start_stop.tell("stop", start_stop.no_sender());
  system.run_until_idle();
  terminate(system)?;
  drain_to(out, &log)?;

  writeln!(out, "[tutorial-2] iot supervisor")?;
  let mut system = quiet_system("iot-system");
  let _sup = system
    .actor_of_named(IotActors::iot_supervisor_props(Arc::clone(&log)), "iot-supervisor")
    .map_err(|e| io::Error::other(format!("{e:?}")))?;
  system.run_until_idle();
  terminate(system)?;
  drain_to(out, &log)
}

fn run_tutorial_3_and_4(out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "[tutorial-3&4] device manager, device group, and device")?;
  let mut system = quiet_system("iot-manager");
  let coordinator = system
    .actor_of_named(IotActors::device_coordinator_props(), "device-manager")
    .map_err(|e| io::Error::other(format!("{e:?}")))?;
  system.run_until_idle();

  let register = |sys: &mut ActorSystem, device_id: &str| -> io::Result<ActorRef> {
    let msg = ManagerMessage::RequestTrackDevice { group_id: "group-1".into(), device_id: device_id.into() };
    match ask_typed::<_, ManagerMessage>(sys, &coordinator, msg)? {
      | ManagerMessage::DeviceRegistered { device } => Ok(device),
      | other => Err(io::Error::other(format!("unexpected reply: {other:?}"))),
    }
  };
  let (dev1, dev2, dev1_again) =
    (register(&mut system, "device-1")?, register(&mut system, "device-2")?, register(&mut system, "device-1")?);
  writeln!(out, "  registered same device-1 ref: {}", dev1 == dev1_again)?;

  let list_req = |request_id| ManagerMessage::RequestDeviceList { request_id, group_id: "group-1".into() };
  if let ManagerMessage::ReplyDeviceList { request_id, ids } =
    ask_typed::<_, ManagerMessage>(&mut system, &coordinator, list_req(1))?
  {
    writeln!(out, "  devices before passivate (req={request_id}): {ids:?}")?;
  }
  let ack1 = ask_typed::<_, DeviceMessage>(
    &mut system,
    &dev1,
    DeviceMessage::RecordTemperature { request_id: 10, value: 24.5 },
  )?;
  let ack2 = ask_typed::<_, DeviceMessage>(
    &mut system,
    &dev2,
    DeviceMessage::RecordTemperature { request_id: 11, value: 31.0 },
  )?;
  if let (
    DeviceMessage::TemperatureRecorded { request_id: r1 },
    DeviceMessage::TemperatureRecorded { request_id: r2 },
  ) = (ack1, ack2)
  {
    writeln!(out, "  recorded acks: [{r1}, {r2}]")?;
  }
  let all_req = ManagerMessage::RequestAllTemperatures { request_id: 20, group_id: "group-1".into() };
  if let ManagerMessage::RespondAllTemperatures { request_id, temperatures } =
    ask_typed::<_, ManagerMessage>(&mut system, &coordinator, all_req)?
  {
    write_readings(out, "group query", request_id, &temperatures)?;
  }
  dev2.tell(DeviceMessage::Passivate, dev2.no_sender());
  system.run_until_idle();
  if let ManagerMessage::ReplyDeviceList { request_id, ids } =
    ask_typed::<_, ManagerMessage>(&mut system, &coordinator, list_req(2))?
  {
    writeln!(out, "  devices after passivate (req={request_id}): {ids:?}")?;
  }
  terminate(system)
}

fn run_tutorial_5(out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "[tutorial-5] device group query timeout aggregation")?;
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("iot-query", Arc::new(ChannelBoundary::new()), setup);
  let clock = Arc::new(ManualClock(AtomicU64::new(0)));
  system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let d1 = system.actor_of(IotActors::device_props("group-q", "device-1"));
  let d2 = system.actor_of(IotActors::device_props("group-q", "device-2"));
  let d3 = system.actor_of(IotActors::stop_on_read_props());
  let d4 = system.actor_of(IotActors::silent_device_props());
  let _ack =
    ask_typed::<_, DeviceMessage>(&mut system, &d1, DeviceMessage::RecordTemperature { request_id: 1, value: 24.5 })?;

  let devices = BTreeMap::from([
    ("device-1".into(), d1),
    ("device-2".into(), d2),
    ("device-3".into(), d3),
    ("device-4".into(), d4),
  ]);
  let slot: Arc<Mutex<Option<ManagerMessage>>> = Arc::default();
  let requester = system.function_ref("query-requester", {
    let slot = Arc::clone(&slot);
    move |_, msg| {
      if let Some(reply) = msg.downcast_ref::<ManagerMessage>() {
        *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(reply.clone());
      }
    }
  });
  let _q = system.actor_of(IotActors::device_group_query_props(devices, 42, requester, Duration::from_millis(50)));
  system.run_until_idle();
  for _ in 0..6 {
    clock.0.fetch_add(u64::try_from(TICK.as_nanos()).unwrap_or(u64::MAX), Ordering::AcqRel);
    system.run_until_idle();
  }
  let response =
    slot.lock().unwrap_or_else(PoisonError::into_inner).take().ok_or_else(|| io::Error::other("missing reply"))?;
  if let ManagerMessage::RespondAllTemperatures { request_id, temperatures } = response {
    write_readings(out, "timeout aggregation", request_id, &temperatures)?;
  }
  terminate(system)
}

fn main() -> io::Result<()> {
  run_example(|out| {
    run_tutorials_1_and_2(out)?;
    run_tutorial_3_and_4(out)?;
    run_tutorial_5(out)
  })
}
