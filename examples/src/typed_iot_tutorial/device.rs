// SPDX-License-Identifier: Apache-2.0

//! Device actor and its protocol (Pekko `typed/tutorial_5/Device.scala`).

mod device_command;
mod respond_temperature;
mod temperature_recorded;

pub use device_command::DeviceCommand;
pub use respond_temperature::RespondTemperature;
pub use temperature_recorded::TemperatureRecorded;

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};

/// Device that keeps its last temperature reading.
pub struct Device;

impl Device {
  /// Returns the behavior of device `device_id` in group `group_id`, with no reading yet.
  #[must_use]
  pub fn behavior(group_id: impl Into<String>, device_id: impl Into<String>) -> Behavior<DeviceCommand> {
    let group_id = group_id.into();
    let device_id = device_id.into();
    Behaviors::setup(move |ctx: &mut dyn ActorContext<DeviceCommand>| {
      ctx.log().info(&format!("Device actor {group_id}-{device_id} started"));
      active(group_id.clone(), device_id.clone(), None)
    })
  }
}

fn active(group_id: String, device_id: String, last_reading: Option<f64>) -> Behavior<DeviceCommand> {
  let msg_group = group_id.clone();
  let msg_device = device_id.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<DeviceCommand>, cmd: DeviceCommand| match cmd {
      | DeviceCommand::RecordTemperature { request_id, value, reply_to } => {
        ctx.log().info(&format!("Recorded temperature reading {value} with {request_id}"));
        reply_to.tell(TemperatureRecorded { request_id });
        active(msg_group.clone(), msg_device.clone(), Some(value))
      },
      | DeviceCommand::ReadTemperature { request_id, reply_to } => {
        reply_to.tell(RespondTemperature { request_id, device_id: msg_device.clone(), value: last_reading });
        Behaviors::same()
      },
      | DeviceCommand::Passivate => Behaviors::stopped(),
    },
    move |ctx: &mut dyn ActorContext<DeviceCommand>, signal: &Signal| {
      if matches!(signal, Signal::PostStop) {
        ctx.log().info(&format!("Device actor {group_id}-{device_id} stopped"));
      }
      Behaviors::same()
    },
  )
}
