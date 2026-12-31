// SPDX-License-Identifier: Apache-2.0

//! Typed IoT tutorial example for `fraktor-examples`.
//!
//! Ported from Pekko v2.0.0 typed tutorials 1 through 5
//! (`docs/src/test/scala/typed/tutorial_1/` through `docs/src/test/scala/typed/tutorial_5/`):
//! - Tutorial 1: Actor hierarchy (`Behaviors::setup`, child paths, start/stop `PostStop` order)
//! - Tutorial 2: Top-level `IotSupervisor` (`Behavior<Infallible>`)
//! - Tutorial 3 & 4: `Device` actor (`RecordTemperature`, `ReadTemperature`, `Passivate`)
//! - Tutorial 4: `DeviceGroup` and `DeviceManager` (`watch_with`, registration, device listing)
//! - Tutorial 5: `DeviceGroupQuery` (`Behaviors::with_timers`, `message_adapter`, timeout
//!   aggregation)
//!
//! The actors live in `fraktor_examples::typed_iot_tutorial`, so this example and its tests run the same code.
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_iot_tutorial`

use std::{
  collections::BTreeMap,
  io::{self, Write},
  mem,
  sync::{mpsc, Arc, Mutex, PoisonError},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_port::Clock;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_examples::{
  run_example,
  typed_iot_tutorial::{
    actor_hierarchy_experiments::{PrintMyActorRefActor, StartStopActor1},
    device::{Device, DeviceCommand},
    device_coordinator::{DeviceCoordinator, DeviceManagerCommand, RespondAllTemperatures},
    device_group_query::DeviceGroupQuery,
    IotSupervisor,
  },
  typed_scheduler::{drive_for, ManualClock, TICK_STEP},
};

const QUERY_TIMEOUT: Duration = Duration::from_millis(50);

type EventLog = Arc<Mutex<Vec<String>>>;

fn record_event(log: &EventLog, event: impl Into<String>) {
  log.lock().unwrap_or_else(PoisonError::into_inner).push(event.into());
}

fn drain_events(log: &EventLog) -> Vec<String> {
  let mut guard = log.lock().unwrap_or_else(PoisonError::into_inner);
  mem::take(&mut *guard)
}

fn quiet_system<T: Send + 'static>(guardian: Behavior<T>, name: &str) -> ActorSystem<T> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorSystem::with_setup(guardian, name, Arc::new(ChannelBoundary::new()), setup)
}

fn terminate_typed<T: Send + 'static>(system: ActorSystem<T>) {
  let terminated = system.terminate();
  system.classic().downgrade().run_until_idle();
  terminated.await_result(Duration::from_secs(5));
}

fn await_reply<T>(system: &ActorSystem<impl Send + 'static>, rx: &mpsc::Receiver<T>, max: Duration) -> io::Result<T> {
  let weak = system.classic().downgrade();
  let deadline = Instant::now() + max;
  loop {
    weak.run_until_idle();
    if let Ok(value) = rx.try_recv() {
      return Ok(value);
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
      return Err(io::Error::other("timed out waiting for typed actor reply"));
    }
    weak.await_envelope(remaining.min(Duration::from_millis(10)));
  }
}

fn collector_behavior<T: Send + 'static>(tx: mpsc::Sender<T>) -> Behavior<T> {
  let sender = Arc::new(Mutex::new(tx));
  Behaviors::receive_message(move |message: T| {
    if let Ok(guard) = sender.lock() {
      let _sent = guard.send(message);
    }
    Behaviors::same()
  })
}

fn run_tutorial_1(out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "[tutorial-1] actor hierarchy and start/stop lifecycle")?;
  let log: EventLog = Arc::default();
  let main_log = Arc::clone(&log);
  let guardian = Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, msg: String| {
    if msg == "start" {
      let first_ref = ctx.spawn(PrintMyActorRefActor::behavior(Arc::clone(&main_log)), "first-actor");
      record_event(&main_log, format!("First: {}", first_ref.path()));
      first_ref.tell(String::from("printit"));
      return Behaviors::same();
    }
    if msg == "start-stop" {
      let first = ctx.spawn(StartStopActor1::behavior(Arc::clone(&main_log)), "first");
      first.tell(String::from("stop"));
      return Behaviors::same();
    }
    Behaviors::unhandled()
  });

  let system = quiet_system(guardian, "iot-hierarchy");
  system.tell(String::from("start"));
  system.classic().downgrade().run_until_idle();
  system.tell(String::from("start-stop"));
  system.classic().downgrade().run_until_idle();
  terminate_typed(system);

  for event in drain_events(&log) {
    writeln!(out, "  {event}")?;
  }
  Ok(())
}

fn run_tutorial_2(out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "[tutorial-2] iot supervisor")?;
  let log: EventLog = Arc::default();
  let system = quiet_system(IotSupervisor::behavior(Arc::clone(&log)), "iot-system");
  system.classic().downgrade().run_until_idle();
  terminate_typed(system);

  for event in drain_events(&log) {
    writeln!(out, "  {event}")?;
  }
  Ok(())
}

fn run_tutorial_3_and_4(out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "[tutorial-3&4] device manager, device group, and device")?;
  let system = quiet_system(DeviceCoordinator::behavior(), "iot-manager");

  let (reg_tx, reg_rx) = mpsc::channel();
  let reg_collector = system
    .system_actor_of(collector_behavior(reg_tx), "reg-collector")
    .map_err(|err| io::Error::other(format!("failed to spawn collector: {err}")))?;
  let (list_tx, list_rx) = mpsc::channel();
  let list_collector = system
    .system_actor_of(collector_behavior(list_tx), "list-collector")
    .map_err(|err| io::Error::other(format!("failed to spawn collector: {err}")))?;
  let (rec_tx, rec_rx) = mpsc::channel();
  let rec_collector = system
    .system_actor_of(collector_behavior(rec_tx), "rec-collector")
    .map_err(|err| io::Error::other(format!("failed to spawn collector: {err}")))?;
  let (all_tx, all_rx) = mpsc::channel();
  let all_collector = system
    .system_actor_of(collector_behavior(all_tx), "all-collector")
    .map_err(|err| io::Error::other(format!("failed to spawn collector: {err}")))?;

  system.tell(DeviceManagerCommand::RequestTrackDevice {
    group_id: String::from("group-1"),
    device_id: String::from("device-1"),
    reply_to: reg_collector.clone(),
  });
  let dev1 = await_reply(&system, &reg_rx, Duration::from_secs(2))?.device;

  system.tell(DeviceManagerCommand::RequestTrackDevice {
    group_id: String::from("group-1"),
    device_id: String::from("device-2"),
    reply_to: reg_collector.clone(),
  });
  let dev2 = await_reply(&system, &reg_rx, Duration::from_secs(2))?.device;

  system.tell(DeviceManagerCommand::RequestTrackDevice {
    group_id: String::from("group-1"),
    device_id: String::from("device-1"),
    reply_to: reg_collector,
  });
  let dev1_again = await_reply(&system, &reg_rx, Duration::from_secs(2))?.device;
  writeln!(out, "  registered same device-1 ref: {}", dev1 == dev1_again)?;

  system.tell(DeviceManagerCommand::RequestDeviceList {
    request_id: 1,
    group_id: String::from("group-1"),
    reply_to: list_collector.clone(),
  });
  let list_before = await_reply(&system, &list_rx, Duration::from_secs(2))?;
  writeln!(out, "  devices before passivate (req={}): {:?}", list_before.request_id, list_before.ids)?;

  dev1.tell(DeviceCommand::RecordTemperature { request_id: 10, value: 24.5, reply_to: rec_collector.clone() });
  let ack1 = await_reply(&system, &rec_rx, Duration::from_secs(2))?;
  dev2.tell(DeviceCommand::RecordTemperature { request_id: 11, value: 31.0, reply_to: rec_collector });
  let ack2 = await_reply(&system, &rec_rx, Duration::from_secs(2))?;
  writeln!(out, "  recorded acks: [{}, {}]", ack1.request_id, ack2.request_id)?;

  system.tell(DeviceManagerCommand::RequestAllTemperatures {
    request_id: 20,
    group_id: String::from("group-1"),
    reply_to: all_collector,
  });
  let all = await_reply(&system, &all_rx, Duration::from_secs(2))?;
  write_readings(out, "group query", &all)?;

  dev2.tell(DeviceCommand::Passivate);
  system.classic().downgrade().run_until_idle();
  system.tell(DeviceManagerCommand::RequestDeviceList {
    request_id: 2,
    group_id: String::from("group-1"),
    reply_to: list_collector,
  });
  let list_after = await_reply(&system, &list_rx, Duration::from_secs(2))?;
  writeln!(out, "  devices after passivate (req={}): {:?}", list_after.request_id, list_after.ids)?;

  terminate_typed(system);
  Ok(())
}

fn run_tutorial_5(out: &mut dyn Write) -> io::Result<()> {
  writeln!(out, "[tutorial-5] device group query timeout aggregation")?;
  let (all_tx, all_rx) = mpsc::channel();
  let (rec_tx, rec_rx) = mpsc::channel();

  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let d1 = ctx.spawn(Device::behavior("group-q", "device-1"), "device-1");
    let d2 = ctx.spawn(Device::behavior("group-q", "device-2"), "device-2");
    let d3 = ctx.spawn(
      Behaviors::receive_message(|cmd: DeviceCommand| match cmd {
        | DeviceCommand::ReadTemperature { .. } => Behaviors::stopped(),
        | _ => Behaviors::same(),
      }),
      "device-3",
    );
    let d4 = ctx.spawn(Behaviors::ignore::<DeviceCommand>(), "device-4");
    let rec_collector = ctx.spawn(collector_behavior(rec_tx.clone()), "rec-collector");
    let all_collector = ctx.spawn(collector_behavior(all_tx.clone()), "all-collector");
    d1.tell(DeviceCommand::RecordTemperature { request_id: 1, value: 24.5, reply_to: rec_collector });

    let mut devices = BTreeMap::new();
    devices.insert(String::from("device-1"), d1);
    devices.insert(String::from("device-2"), d2);
    devices.insert(String::from("device-3"), d3);
    devices.insert(String::from("device-4"), d4);

    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, msg: String| {
      if msg == "run-query" {
        let _query =
          ctx.spawn_anonymous(DeviceGroupQuery::behavior(devices.clone(), 42, all_collector.clone(), QUERY_TIMEOUT));
        return Behaviors::same();
      }
      Behaviors::unhandled()
    })
  });

  // The query timeout runs on this clock, so it cannot pass while a device still has to answer.
  let clock = Arc::new(ManualClock::new());
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK_STEP).with_ticks_per_wheel(32))
    .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup(guardian, "iot-query", Arc::new(ChannelBoundary::new()), setup);
  system.run_until_idle();
  let _ack = rec_rx.try_recv().map_err(io::Error::other)?;

  system.tell(String::from("run-query"));
  system.run_until_idle();
  if all_rx.try_recv().is_ok() {
    return Err(io::Error::other("the query answered before its timeout"));
  }
  drive_for(&mut system, &clock, QUERY_TIMEOUT + TICK_STEP);
  let response = all_rx.try_recv().map_err(io::Error::other)?;
  write_readings(out, "timeout aggregation", &response)?;
  terminate_typed(system);
  Ok(())
}

fn write_readings(out: &mut dyn Write, label: &str, response: &RespondAllTemperatures) -> io::Result<()> {
  let parts: Vec<String> = response.temperatures.iter().map(|(id, reading)| format!("{id}={reading}")).collect();
  writeln!(out, "  {label} (req={}): {}", response.request_id, parts.join(", "))
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  run_tutorial_1(out)?;
  run_tutorial_2(out)?;
  run_tutorial_3_and_4(out)?;
  run_tutorial_5(out)?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
