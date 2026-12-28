// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by [`super::Device`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::{RespondTemperature, TemperatureRecorded};

/// Commands accepted by the device actor.
#[derive(Clone, Debug, PartialEq)]
pub enum DeviceCommand {
  /// Asks for the last recorded temperature.
  ReadTemperature {
    /// Correlation id echoed in the reply.
    request_id: u64,
    /// Receiver of the reading.
    reply_to: ActorRef<RespondTemperature>,
  },
  /// Records a new temperature.
  RecordTemperature {
    /// Correlation id echoed in the acknowledgement.
    request_id: u64,
    /// Temperature to record.
    value: f64,
    /// Receiver of the acknowledgement.
    reply_to: ActorRef<TemperatureRecorded>,
  },
  /// Stops the device.
  Passivate,
}
