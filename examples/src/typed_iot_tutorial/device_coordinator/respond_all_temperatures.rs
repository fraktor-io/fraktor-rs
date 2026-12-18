// SPDX-License-Identifier: Apache-2.0

//! Reply to a group temperature query.

use std::collections::BTreeMap;

use super::TemperatureReading;

/// Readings a group query collected, keyed by device id.
#[derive(Clone, Debug, PartialEq)]
pub struct RespondAllTemperatures {
  /// Correlation id of the request.
  pub request_id: u64,
  /// Reading of each device of the group.
  pub temperatures: BTreeMap<String, TemperatureReading>,
}
