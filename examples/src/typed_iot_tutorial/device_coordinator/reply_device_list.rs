// SPDX-License-Identifier: Apache-2.0

//! Reply to a device-list request.

use std::collections::BTreeSet;

/// Ids of the devices a group tracks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplyDeviceList {
  /// Correlation id of the request.
  pub request_id: u64,
  /// Ids of the tracked devices.
  pub ids: BTreeSet<String>,
}
