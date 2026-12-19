// SPDX-License-Identifier: Apache-2.0

//! Group temperature query actor and its protocol (Pekko `typed/tutorial_5/DeviceGroupQuery.scala`).

mod command;
mod device_group_query_value;

pub use command::DeviceGroupQueryCommand;
pub use device_group_query_value::DeviceGroupQuery;
