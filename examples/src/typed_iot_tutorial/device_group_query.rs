// SPDX-License-Identifier: Apache-2.0

//! Group temperature query actor and its protocol (Pekko `typed/tutorial_5/DeviceGroupQuery.scala`).

mod device_group_query_command;

pub use device_group_query_command::DeviceGroupQueryCommand;

use std::{
  collections::{BTreeMap, BTreeSet},
  mem,
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  timer::TimerScheduler,
};

use crate::typed_iot_tutorial::{
  device::{DeviceCommand, RespondTemperature},
  device_coordinator::{RespondAllTemperatures, TemperatureReading},
};

/// Query that asks every device once and answers when all replied, stopped, or `timeout` passed.
pub struct DeviceGroupQuery;

impl DeviceGroupQuery {
  /// Returns the behavior of a query over `device_id_to_actor` that answers `requester`.
  ///
  /// Like Pekko, a query over no devices answers only when `timeout` fires.
  #[must_use]
  pub fn behavior(
    device_id_to_actor: BTreeMap<String, ActorRef<DeviceCommand>>,
    request_id: u64,
    requester: ActorRef<RespondAllTemperatures>,
    timeout: Duration,
  ) -> Behavior<DeviceGroupQueryCommand> {
    Behaviors::setup(move |ctx: &mut dyn ActorContext<DeviceGroupQueryCommand>| {
      let devices = device_id_to_actor.clone();
      let requester = requester.clone();
      let respond_adapter = ctx.message_adapter(DeviceGroupQueryCommand::WrappedRespondTemperature);
      let still_waiting: BTreeSet<String> = devices.keys().cloned().collect();
      for (device_id, device_ref) in &devices {
        ctx.watch_with(device_ref, DeviceGroupQueryCommand::DeviceTerminated { device_id: device_id.clone() });
        device_ref.tell(DeviceCommand::ReadTemperature { request_id: 0, reply_to: respond_adapter.clone() });
      }
      Behaviors::try_with_timers(move |timers: TimerScheduler<DeviceGroupQueryCommand>| {
        timers.start_single_timer("collection-timeout", DeviceGroupQueryCommand::CollectionTimeout, timeout)?;
        Ok(active(QueryState {
          request_id,
          requester: requester.clone(),
          replies_so_far: BTreeMap::new(),
          still_waiting: still_waiting.clone(),
        }))
      })
    })
  }
}

#[derive(Clone)]
struct QueryState {
  request_id: u64,
  requester: ActorRef<RespondAllTemperatures>,
  replies_so_far: BTreeMap<String, TemperatureReading>,
  still_waiting: BTreeSet<String>,
}

impl QueryState {
  fn record_reading(mut self, response: RespondTemperature) -> Behavior<DeviceGroupQueryCommand> {
    let reading = match response.value {
      | Some(value) => TemperatureReading::Temperature(value),
      | None => TemperatureReading::TemperatureNotAvailable,
    };
    self.replies_so_far.insert(response.device_id.clone(), reading);
    self.still_waiting.remove(&response.device_id);
    self.respond_when_all_collected()
  }

  fn record_terminated(mut self, device_id: String) -> Behavior<DeviceGroupQueryCommand> {
    if self.still_waiting.remove(&device_id) {
      self.replies_so_far.insert(device_id, TemperatureReading::DeviceNotAvailable);
    }
    self.respond_when_all_collected()
  }

  fn record_timeout(mut self) -> Behavior<DeviceGroupQueryCommand> {
    for device_id in mem::take(&mut self.still_waiting) {
      self.replies_so_far.insert(device_id, TemperatureReading::DeviceTimedOut);
    }
    self.respond_when_all_collected()
  }

  fn respond_when_all_collected(self) -> Behavior<DeviceGroupQueryCommand> {
    if self.still_waiting.is_empty() {
      self.requester.tell(RespondAllTemperatures { request_id: self.request_id, temperatures: self.replies_so_far });
      Behaviors::stopped()
    } else {
      active(self)
    }
  }
}

fn active(state: QueryState) -> Behavior<DeviceGroupQueryCommand> {
  Behaviors::receive_message(move |cmd: DeviceGroupQueryCommand| match cmd {
    | DeviceGroupQueryCommand::WrappedRespondTemperature(resp) => state.clone().record_reading(resp),
    | DeviceGroupQueryCommand::DeviceTerminated { device_id } => state.clone().record_terminated(device_id),
    | DeviceGroupQueryCommand::CollectionTimeout => state.clone().record_timeout(),
  })
}
