// SPDX-License-Identifier: Apache-2.0

//! Typed IoT tutorial actors shared by the `typed_iot_tutorial` example and its tests.
//!
//! Origin:
//! Pekko v2.0.0 `docs/src/test/scala/typed/tutorial_1/ActorHierarchyExperiments.scala`,
//! `docs/src/test/scala/typed/tutorial_2/IotSupervisor.scala`, and
//! `docs/src/test/scala/typed/tutorial_5/` (`Device`, `DeviceGroup`, `DeviceManager`, `DeviceGroupQuery`)

mod device;
mod device_command;
mod device_coordinator;
mod device_group;
mod device_group_command;
mod device_group_query;
mod device_group_query_command;
mod device_manager_command;
mod device_registered;
mod iot_supervisor;
mod print_my_actor_ref_actor;
mod reply_device_list;
mod respond_all_temperatures;
mod respond_temperature;
mod start_stop_actor1;
mod start_stop_actor2;
mod temperature_reading;
mod temperature_recorded;

use std::sync::{Arc, Mutex, PoisonError};

pub use device::Device;
pub use device_command::DeviceCommand;
pub use device_coordinator::DeviceCoordinator;
pub use device_group::DeviceGroup;
pub use device_group_command::DeviceGroupCommand;
pub use device_group_query::DeviceGroupQuery;
pub use device_group_query_command::DeviceGroupQueryCommand;
pub use device_manager_command::DeviceManagerCommand;
pub use device_registered::DeviceRegistered;
pub use iot_supervisor::IotSupervisor;
pub use print_my_actor_ref_actor::PrintMyActorRefActor;
pub use reply_device_list::ReplyDeviceList;
pub use respond_all_temperatures::RespondAllTemperatures;
pub use respond_temperature::RespondTemperature;
pub use start_stop_actor1::StartStopActor1;
pub use start_stop_actor2::StartStopActor2;
pub use temperature_reading::TemperatureReading;
pub use temperature_recorded::TemperatureRecorded;

fn record_event(log: &Arc<Mutex<Vec<String>>>, event: impl Into<String>) {
  log.lock().unwrap_or_else(PoisonError::into_inner).push(event.into());
}
