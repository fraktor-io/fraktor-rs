// SPDX-License-Identifier: Apache-2.0

use std::{
  env::var,
  sync::mpsc::{channel, TryRecvError},
};

use super::*;

/// Real time in tests, scaled as in the other tests of this repository.
fn dilated(duration: Duration) -> Duration {
  let factor = var("FRAKTOR_TEST_TIME_FACTOR").map_or(1.0, |factor| factor.parse().expect("read the time factor"));
  duration.mul_f64(factor)
}

#[test]
fn a_slow_trial_does_not_stall_while_its_batches_end_in_time() {
  let limit = Duration::from_secs(90);
  let second = Duration::from_secs(1);
  let watchdog = Watchdog::new(limit);
  let mut now = Duration::ZERO;
  for _ in 0..100 {
    now += limit - second;
    assert_eq!(watchdog.remaining_at(now), second);
    watchdog.progress_at(now);
    assert_eq!(watchdog.remaining_at(now), limit);
  }
  assert_eq!(watchdog.remaining_at(now + limit), Duration::ZERO);
  assert_eq!(watchdog.remaining_at(now + 2 * limit), Duration::ZERO);
}

#[test]
fn progress_after_the_clock_was_read_does_not_shorten_the_time_left() {
  let watchdog = Watchdog::new(Duration::from_secs(90));
  watchdog.progress_at(Duration::from_secs(2));
  assert_eq!(watchdog.remaining_at(Duration::from_secs(1)), Duration::from_secs(90));
}

#[test]
fn the_watchdog_waits_while_there_is_progress_and_then_reports_the_stall_once() {
  let limit = dilated(Duration::from_millis(500));
  let watchdog = Arc::new(Watchdog::new(limit));
  let (stall, stalled) = channel();
  watchdog.watch(move || stall.send(()).expect("report the stall"));
  let start = Instant::now();
  while start.elapsed() < 3 * limit {
    assert_eq!(stalled.try_recv(), Err(TryRecvError::Empty));
    watchdog.progress();
    sleep(limit / 20);
  }
  assert_eq!(stalled.recv_timeout(dilated(Duration::from_secs(30))), Ok(()));
  assert!(stalled.recv().is_err(), "the stall was reported twice");
}
