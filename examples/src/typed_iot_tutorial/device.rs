// SPDX-License-Identifier: Apache-2.0

//! Device actor and its protocol (Pekko `typed/tutorial_5/Device.scala`).

mod command;
mod device_value;
mod respond_temperature;
mod temperature_recorded;

pub use command::DeviceCommand;
pub use device_value::Device;
pub use respond_temperature::RespondTemperature;
pub use temperature_recorded::TemperatureRecorded;
