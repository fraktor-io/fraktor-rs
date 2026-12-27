// SPDX-License-Identifier: Apache-2.0

use std::{
  sync::{
    mpsc::{channel, Receiver},
    Arc, Barrier,
  },
  thread::{scope, Builder},
  time::Duration,
};

use criterion::black_box;

use super::protocol::{await_reply, ActorInit, Address, Backend, Batch, Rally, Receipt, Tally, Work};

pub(super) const ROUNDS: usize = 1_000;
pub(super) const MESSAGES: usize = 10_000;
pub(super) const ACTORS: usize = 1_000;
pub(super) const PAIR_ROUNDS: usize = 300;
const PRODUCERS: usize = 4;

/// Runs a scenario's batch as often as the measurement needs. Set-up and
/// tear-down of the scenario stay outside of `repeat`.
pub(super) trait Repeat {
  fn repeat(&mut self, batch: impl FnMut());
}

struct RunningActors {
  addresses: Vec<Address>,
  stopped:   Receiver<Receipt>,
}

impl RunningActors {
  fn spawn(backend: &mut dyn Backend, count: usize, batch: Option<Batch>) -> Self {
    let (stopped, stop_receipts) = channel();
    let actors = (0..count).map(|id| ActorInit { id, stopped: stopped.clone(), batch: batch.clone() }).collect();
    let addresses = backend.spawn_batch(actors);
    assert_eq!(addresses.len(), count);
    Self { addresses, stopped: stop_receipts }
  }

  fn stop(self, expected: impl Fn(usize) -> Tally) {
    for address in &self.addresses {
      address(Work::Stop);
    }
    check_batch(&self.stopped, self.addresses.len(), "stop", expected);
  }
}

fn check_batch(receipts: &Receiver<Receipt>, count: usize, operation: &str, expected: impl Fn(usize) -> Tally) {
  let mut seen = vec![false; count];
  for _ in 0..count {
    let Receipt { id, tally } = black_box(await_reply(receipts, operation));
    assert!(id < count && !seen[id], "{operation}: invalid or duplicate actor ID {id}");
    seen[id] = true;
    assert_eq!(tally, expected(id), "{operation}: actor {id}");
  }
  assert!(receipts.try_recv().is_err(), "{operation}: unexpected extra receipt");
}

fn sequence_tally(count: usize) -> Tally {
  Tally { count, checksum: count * (count - 1) / 2 }
}

fn snapshot(address: &Address) -> Tally {
  let (reply, received) = channel();
  address(Work::Snapshot(reply));
  black_box(await_reply(&received, "snapshot"))
}

pub(super) fn ping_pong(batches: &mut impl Repeat, backend: &mut dyn Backend) {
  let pair = RunningActors::spawn(backend, 2, None);
  let [initiator, responder] = pair.addresses.as_slice() else { unreachable!("expected two actors") };
  assert_eq!(snapshot(initiator), Tally::default());
  assert_eq!(snapshot(responder), Tally::default());
  let (complete, completed) = channel();
  let expected = sequence_tally(ROUNDS);
  batches.repeat(|| {
    Rally::start(initiator, responder, black_box(ROUNDS), complete.clone());
    assert_eq!(black_box(await_reply(&completed, "ping-pong")), expected);
    assert_eq!(snapshot(responder), expected);
  });
  pair.stop(|_| Tally::default());
}

/// Runs `PAIRS` ping-pongs of `PAIR_ROUNDS` round trips at the same time.
pub(super) fn ping_pong_pairs<const PAIRS: usize>(batches: &mut impl Repeat, backend: &mut dyn Backend) {
  let actors = RunningActors::spawn(backend, 2 * PAIRS, None);
  let (complete, completed) = channel();
  let expected = sequence_tally(PAIR_ROUNDS);
  let (pairs, _) = actors.addresses.as_chunks::<2>();
  batches.repeat(|| {
    for [initiator, responder] in pairs {
      Rally::start(initiator, responder, black_box(PAIR_ROUNDS), complete.clone());
    }
    for _ in 0..PAIRS {
      assert_eq!(black_box(await_reply(&completed, "ping-pong pairs")), expected);
    }
    for [_, responder] in pairs {
      assert_eq!(snapshot(responder), expected);
    }
  });
  actors.stop(|_| Tally::default());
}

/// Gives each of `ACTORS` idle actors `MICROS` microseconds of work, one after
/// the other, and waits for all of them.
pub(super) fn burst<const ACTORS: usize, const MICROS: u64>(batches: &mut impl Repeat, backend: &mut dyn Backend) {
  let actors = RunningActors::spawn(backend, ACTORS, None);
  let (reply, received) = channel();
  let expected = |id| Tally { count: 1, checksum: id };
  batches.repeat(|| {
    for address in &actors.addresses {
      address(Work::Busy(black_box(Duration::from_micros(MICROS)), reply.clone()));
    }
    check_batch(&received, ACTORS, "burst", expected);
  });
  actors.stop(|_| Tally::default());
}

fn tell_range(address: &Address, first: usize, end: usize) {
  for value in first..end {
    address(Work::Tell(black_box(value)));
  }
}

pub(super) fn tell_throughput(batches: &mut impl Repeat, backend: &mut dyn Backend) {
  let (complete, completed) = channel();
  let actor = RunningActors::spawn(backend, 1, Some(Batch { size: MESSAGES, complete }));
  let address = &actor.addresses[0];
  assert_eq!(snapshot(address), Tally::default());
  let expected = sequence_tally(MESSAGES);
  batches.repeat(|| {
    tell_range(address, 0, MESSAGES);
    assert_eq!(black_box(await_reply(&completed, "tell delivery")), expected);
  });
  actor.stop(|_| Tally::default());
}

pub(super) fn mpsc_contention(batches: &mut impl Repeat, backend: &mut dyn Backend) {
  let (complete, completed) = channel();
  let actor = RunningActors::spawn(backend, 1, Some(Batch { size: MESSAGES, complete }));
  let address = &actor.addresses[0];
  assert_eq!(snapshot(address), Tally::default());
  let expected = sequence_tally(MESSAGES);
  let per_producer = MESSAGES / PRODUCERS;
  assert_eq!(per_producer * PRODUCERS, MESSAGES);
  scope(|scope| {
    let barrier = Arc::new(Barrier::new(PRODUCERS));
    let (done, finished) = channel();
    let producers: Vec<_> = (0..PRODUCERS)
      .map(|producer| {
        let (start, started) = channel();
        let barrier = Arc::clone(&barrier);
        let done = done.clone();
        Builder::new()
          .name(format!("compare-producer-{producer}"))
          .spawn_scoped(scope, move || {
            while started.recv().is_ok() {
              barrier.wait();
              let first = producer * per_producer;
              tell_range(address, first, first + per_producer);
              done.send(()).expect("producer completion receiver disappeared");
            }
          })
          .expect("start producer thread");
        start
      })
      .collect();
    batches.repeat(|| {
      for producer in &producers {
        producer.send(()).expect("start a batch on each producer");
      }
      for _ in &producers {
        await_reply(&finished, "producer batch");
      }
      assert_eq!(black_box(await_reply(&completed, "MPSC delivery")), expected);
    });
  });
  actor.stop(|_| Tally::default());
}

pub(super) fn spawn_lifecycle(batches: &mut impl Repeat, backend: &mut dyn Backend) {
  batches.repeat(|| hold_actors(backend, ACTORS, || ()));
}

/// Spawns `count` actors, waits until each has answered one message, runs
/// `holding` while all of them are idle, and stops them.
pub(super) fn hold_actors(backend: &mut dyn Backend, count: usize, holding: impl FnOnce()) {
  let expected = |id| Tally { count: 1, checksum: id };
  let actors = RunningActors::spawn(backend, count, None);
  {
    let (reply, received) = channel();
    for (id, address) in actors.addresses.iter().enumerate() {
      address(Work::Probe(black_box(id), reply.clone()));
    }
    check_batch(&received, count, "first reply", expected);
  }
  holding();
  actors.stop(expected);
}
