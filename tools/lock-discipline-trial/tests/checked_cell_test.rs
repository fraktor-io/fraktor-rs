// SPDX-License-Identifier: Apache-2.0

//! The detector inside a `LockCell` names where the lock was taken again and
//! where its holder took it.

extern crate kernel_test_host;

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{run_bounded, Ending};
use lock_discipline_trial::{CheckedCell, SpinRawLock};

use std::thread;
const PANIC_LIMIT: Duration = Duration::from_secs(10);

fn cell() -> CheckedCell<u32> {
  CheckedCell::new(Box::new(SpinRawLock::default()), "index values", 0)
}

#[test]
fn a_reentry_names_both_call_sites() {
  let ending = run_bounded(PANIC_LIMIT, || {
    let cell = cell();
    cell.with(|_| {
      cell.with(|value| *value += 1);
    });
  });
  let Ending::Panicked(message) = ending else { panic!("expected a panic, got {ending:?}") };
  assert!(message.starts_with("lock `index values` taken again at "), "{message}");
  let sites: Vec<&str> = message.matches("checked_cell_test.rs:").collect();
  assert_eq!(sites.len(), 2, "both sites are named: {message}");
  let outer = message.split("which took it at ").nth(1).expect("the holder's site");
  let inner = message.split(" taken again at ").nth(1).expect("the re-entry site");
  assert_ne!(outer.split(':').nth(1), inner.split(':').nth(1), "{message}");
}

#[test]
fn sequential_and_concurrent_uses_do_not_panic() {
  let cell = Arc::new(cell());
  cell.with(|value| *value += 1);
  cell.with(|value| *value += 1);
  let workers: Vec<_> = (0..4)
    .map(|_| {
      let cell = Arc::clone(&cell);
      thread::spawn(move || (0..10_000).for_each(|_| cell.with(|value| *value += 1)))
    })
    .collect();
  workers.into_iter().for_each(|worker| worker.join().expect("no worker is taken for a re-entry"));
  assert_eq!(cell.with(|value| *value), 40_002);
}
