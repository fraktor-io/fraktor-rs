// SPDX-License-Identifier: Apache-2.0

//! Device manager actor and its protocol (Pekko `typed/tutorial_5/DeviceManager.scala`).

mod command;
mod device_coordinator_value;
mod device_registered;
mod reply_device_list;
mod respond_all_temperatures;
mod temperature_reading;

pub use command::DeviceManagerCommand;
pub use device_coordinator_value::DeviceCoordinator;
pub use device_registered::DeviceRegistered;
pub use reply_device_list::ReplyDeviceList;
pub use respond_all_temperatures::RespondAllTemperatures;
pub use temperature_reading::TemperatureReading;
