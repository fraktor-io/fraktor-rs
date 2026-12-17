// SPDX-License-Identifier: Apache-2.0
#[derive(Clone, Copy)]
pub enum Notification {
  Inventory,
  Start,
  Tests,
  Lints,
  Verify,
  Cancel,
  Failure,
}
