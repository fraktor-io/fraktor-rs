// SPDX-License-Identifier: Apache-2.0

//! Messages accepted by the typed rate limiter.

use super::Request;

/// Requests from callers and the limiter's refill timer.
#[derive(Clone)]
pub enum Command {
  /// Acquires a permit immediately or waits for the next refill.
  Acquire(Request),
  /// Adds one permit when the fixed-delay timer fires.
  Refill,
}
