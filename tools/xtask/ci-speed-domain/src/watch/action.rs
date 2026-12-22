// SPDX-License-Identifier: Apache-2.0
/// What to do about the notice after an event. Nothing closes a notice automatically.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
  /// Send nothing.
  Nothing,
  /// Send a new notice.
  Open,
  /// Send the open notice again with one more metric.
  Append,
  /// Send the open notice again, because its delivery was not acknowledged.
  Resend,
}
