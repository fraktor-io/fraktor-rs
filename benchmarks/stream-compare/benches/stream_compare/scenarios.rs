// SPDX-License-Identifier: Apache-2.0

use std::sync::mpsc::channel;

use criterion::black_box;

use super::protocol::{await_reply, Backend, Tally, Workload};

/// Runs a scenario's batch as often as the measurement needs. Set-up and
/// tear-down of the scenario stay outside of `repeat`.
pub(super) trait Repeat {
  fn repeat(&mut self, batch: impl FnMut());
}

/// Materializes a stream of `ELEMENTS` elements per batch and waits until its consumer has folded
/// all of them.
pub(super) fn run_workload(batches: &mut impl Repeat, backend: &mut dyn Backend, workload: Workload) {
  let (done, finished) = channel();
  let start = backend.prepare(workload, done);
  let check = workload.check();
  batches.repeat(|| {
    start();
    check(black_box(await_reply(&finished, "stream completion")));
  });
  assert!(finished.try_recv().is_err(), "{workload:?}: a stream completed twice");
}

/// Materializes `count` streams, waits until each has passed one element, runs `holding` while all
/// of them are idle, and completes them.
pub(super) fn hold_streams(backend: &mut dyn Backend, count: usize, holding: impl FnOnce()) {
  let (seen, passed) = channel();
  let (done, finished) = channel();
  let inlets = backend.open(count, seen, done);
  assert_eq!(inlets.len(), count);
  let mut open = vec![true; count];
  for (id, inlet) in inlets.iter().enumerate() {
    inlet.push(black_box(id as u64));
  }
  for _ in 0..count {
    let id = await_reply(&passed, "first element") as usize;
    assert!(id < count && open[id], "invalid or repeated element {id}");
    open[id] = false;
  }
  holding();
  drop(inlets);
  let mut checksum = 0;
  for _ in 0..count {
    let tally: Tally = await_reply(&finished, "completion of an idle stream");
    assert_eq!((tally.items, tally.elements), (1, 1), "an idle stream lost or repeated its element");
    checksum += tally.checksum;
  }
  // Every stream reports its number plus one.
  assert_eq!(checksum, (count * (count + 1) / 2) as u64, "an idle stream changed its element");
}
