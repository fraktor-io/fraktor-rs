// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// Protect running and pending signals from cancellation by later arrivals.
pub fn signal_allowed(named_signal: bool, review_event: bool, cancel: bool, isolated: bool) -> bool {
  !(named_signal || review_event) || (!cancel && isolated)
}
