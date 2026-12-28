// SPDX-License-Identifier: Apache-2.0

//! Device manager actor and its protocol (Pekko `typed/tutorial_5/DeviceManager.scala`).

mod device_manager_command;
mod device_registered;
mod reply_device_list;
mod respond_all_temperatures;
mod temperature_reading;

pub use device_manager_command::DeviceManagerCommand;
pub use device_registered::DeviceRegistered;
pub use reply_device_list::ReplyDeviceList;
pub use respond_all_temperatures::RespondAllTemperatures;
pub use temperature_reading::TemperatureReading;

use std::collections::{BTreeMap, BTreeSet};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};

use crate::typed_iot_tutorial::device_group::{DeviceGroup, DeviceGroupCommand};

/// Device manager (Pekko `DeviceManager`) that spawns one group per group id and forwards requests to it.
pub struct DeviceCoordinator;

impl DeviceCoordinator {
  /// Returns the behavior of a device manager with no groups.
  #[must_use]
  pub fn behavior() -> Behavior<DeviceManagerCommand> {
    Behaviors::setup(|ctx: &mut dyn ActorContext<DeviceManagerCommand>| {
      ctx.log().info("DeviceManager started");
      active(BTreeMap::new())
    })
  }
}

fn active(groups: BTreeMap<String, ActorRef<DeviceGroupCommand>>) -> Behavior<DeviceManagerCommand> {
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<DeviceManagerCommand>, cmd: DeviceManagerCommand| match cmd {
      | DeviceManagerCommand::RequestTrackDevice { group_id, device_id, reply_to } => {
        let forward = DeviceGroupCommand::RequestTrackDevice { group_id: group_id.clone(), device_id, reply_to };
        if let Some(group_ref) = groups.get(&group_id) {
          group_ref.tell(forward);
          return Behaviors::same();
        }
        ctx.log().info(&format!("Creating device group actor for {group_id}"));
        let group_ref = ctx.spawn(DeviceGroup::behavior(&group_id), &format!("group-{group_id}"));
        ctx.watch_with(&group_ref, DeviceManagerCommand::DeviceGroupTerminated { group_id: group_id.clone() });
        group_ref.tell(forward);
        let mut next_groups = groups.clone();
        next_groups.insert(group_id, group_ref);
        active(next_groups)
      },
      | DeviceManagerCommand::RequestDeviceList { request_id, group_id, reply_to } => {
        if let Some(group_ref) = groups.get(&group_id) {
          group_ref.tell(DeviceGroupCommand::RequestDeviceList { request_id, group_id, reply_to });
        } else {
          reply_to.tell(ReplyDeviceList { request_id, ids: BTreeSet::new() });
        }
        Behaviors::same()
      },
      | DeviceManagerCommand::RequestAllTemperatures { request_id, group_id, reply_to } => {
        if let Some(group_ref) = groups.get(&group_id) {
          group_ref.tell(DeviceGroupCommand::RequestAllTemperatures { request_id, group_id, reply_to });
        } else {
          reply_to.tell(RespondAllTemperatures { request_id, temperatures: BTreeMap::new() });
        }
        Behaviors::same()
      },
      | DeviceManagerCommand::DeviceGroupTerminated { group_id } => {
        ctx.log().info(&format!("Device group actor for {group_id} has been terminated"));
        let mut next_groups = groups.clone();
        next_groups.remove(&group_id);
        active(next_groups)
      },
    },
    |ctx: &mut dyn ActorContext<DeviceManagerCommand>, signal: &Signal| {
      if matches!(signal, Signal::PostStop) {
        ctx.log().info("DeviceManager stopped");
      }
      Behaviors::same()
    },
  )
}
