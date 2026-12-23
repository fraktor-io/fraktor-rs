// SPDX-License-Identifier: Apache-2.0

//! Real-time waits scaled by `FRAKTOR_TEST_TIME_FACTOR`.

use std::{env, future::Future, time::Duration};

use tokio::time::timeout;

/// Returns `duration` times the test time factor, which is at least 1.
pub(crate) fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite())
    .map_or(1.0, |factor| factor.max(1.0));
  duration.mul_f64(factor)
}

/// Waits for `future`, and fails the test when it takes too long.
pub(crate) async fn within_deadline<T>(what: &str, future: impl Future<Output = T>) -> T {
  match timeout(dilated(Duration::from_secs(10)), future).await {
    | Ok(value) => value,
    | Err(_) => panic!("timed out waiting for {what}"),
  }
}
