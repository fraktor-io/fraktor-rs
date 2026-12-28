// SPDX-License-Identifier: Apache-2.0

//! Device group actor and its protocol (Pekko `typed/tutorial_5/DeviceGroup.scala`).

mod device_group_command;

pub use device_group_command::DeviceGroupCommand;

use std::{collections::BTreeMap, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};

use crate::typed_iot_tutorial::{
  device::{Device, DeviceCommand},
  device_coordinator::{DeviceRegistered, ReplyDeviceList},
  device_group_query::DeviceGroupQuery,
};

/// Device group that spawns, watches, lists, and queries its devices.
pub struct DeviceGroup;

impl DeviceGroup {
  /// Returns the behavior of an empty group `group_id`.
  #[must_use]
  pub fn behavior(group_id: impl Into<String>) -> Behavior<DeviceGroupCommand> {
    let group_id = group_id.into();
    Behaviors::setup(move |ctx: &mut dyn ActorContext<DeviceGroupCommand>| {
      ctx.log().info(&format!("DeviceGroup {group_id} started"));
      active(group_id.clone(), BTreeMap::new())
    })
  }
}

fn active(group_id: String, devices: BTreeMap<String, ActorRef<DeviceCommand>>) -> Behavior<DeviceGroupCommand> {
  let sig_group = group_id.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<DeviceGroupCommand>, cmd: DeviceGroupCommand| match cmd {
      | DeviceGroupCommand::RequestTrackDevice { group_id: req_group, device_id, reply_to } => {
        if req_group != group_id {
          ctx
            .log()
            .warn(&format!("Ignoring TrackDevice request for {req_group}. This actor is responsible for {group_id}."));
          return Behaviors::same();
        }
        if let Some(existing) = devices.get(&device_id) {
          reply_to.tell(DeviceRegistered { device: existing.clone() });
          return Behaviors::same();
        }
        ctx.log().info(&format!("Creating device actor for {device_id}"));
        let device_actor = ctx.spawn(Device::behavior(&group_id, &device_id), &format!("device-{device_id}"));
        ctx.watch_with(&device_actor, DeviceGroupCommand::DeviceTerminated { device_id: device_id.clone() });
        let mut next_devices = devices.clone();
        next_devices.insert(device_id, device_actor.clone());
        reply_to.tell(DeviceRegistered { device: device_actor });
        active(group_id.clone(), next_devices)
      },
      | DeviceGroupCommand::RequestDeviceList { request_id, group_id: req_group, reply_to } => {
        if req_group != group_id {
          return Behaviors::unhandled();
        }
        reply_to.tell(ReplyDeviceList { request_id, ids: devices.keys().cloned().collect() });
        Behaviors::same()
      },
      | DeviceGroupCommand::DeviceTerminated { device_id } => {
        ctx.log().info(&format!("Device actor for {device_id} has been terminated"));
        let mut next_devices = devices.clone();
        next_devices.remove(&device_id);
        active(group_id.clone(), next_devices)
      },
      | DeviceGroupCommand::RequestAllTemperatures { request_id, group_id: req_group, reply_to } => {
        if req_group != group_id {
          return Behaviors::unhandled();
        }
        let _query = ctx.spawn_anonymous(DeviceGroupQuery::behavior(
          devices.clone(),
          request_id,
          reply_to,
          Duration::from_secs(3),
        ));
        Behaviors::same()
      },
    },
    move |ctx: &mut dyn ActorContext<DeviceGroupCommand>, signal: &Signal| {
      if matches!(signal, Signal::PostStop) {
        ctx.log().info(&format!("DeviceGroup {sig_group} stopped"));
      }
      Behaviors::same()
    },
  )
}
