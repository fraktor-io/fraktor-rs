// SPDX-License-Identifier: Apache-2.0
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
  Planned,
  InventoryVerified,
  Running,
  TestsComplete,
  LintsComplete,
  EvidenceCollected,
  Verified,
  Failed,
  Cancelled,
}
