// SPDX-License-Identifier: Apache-2.0

//! Device group actor and its protocol (Pekko `typed/tutorial_5/DeviceGroup.scala`).

mod command;
mod device_group_value;

pub use command::DeviceGroupCommand;
pub use device_group_value::DeviceGroup;
