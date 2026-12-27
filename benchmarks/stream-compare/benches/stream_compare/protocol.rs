// SPDX-License-Identifier: Apache-2.0
//! The workloads, the functions their stages apply, and what a correct run reports. Every
//! implementation runs these same functions.

use std::{
  future::Future,
  pin::Pin,
  sync::mpsc::{Receiver, Sender},
  task::{Context, Poll},
  time::Duration,
};

use criterion::black_box;

pub(super) const TIMEOUT: Duration = Duration::from_secs(30);

/// Elements per run of a workload.
pub(super) const ELEMENTS: u64 = 10_000;
/// Elements an asynchronous boundary holds.
pub(super) const BUFFER: u8 = 64;
/// Aggregates that wait for the slow consumer of `Batch` and `Conflate`. It is small, so that the
/// aggregation and not the buffer absorbs the difference in speed.
pub(super) const AGGREGATE_BUFFER: u8 = 1;
/// Futures of a `map_async` stage that are in flight at a time.
pub(super) const PARALLELISM: u8 = 8;
/// Elements an aggregate of `Batch` holds at most.
pub(super) const BATCH_MAX: u8 = 32;
/// Rounds of arithmetic the slow consumer spends on each element it receives.
const WORK_ROUNDS: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Workload {
  /// Source, map, filter and fold without an asynchronous boundary.
  LinearPipeline,
  /// A fast source, a buffer of `BUFFER` elements, and a slow consumer behind an asynchronous
  /// boundary.
  BoundedBackpressure,
  /// `PARALLELISM` futures at a time, whose results keep the order of the elements.
  MapAsync,
  /// The same with the results in the order of completion.
  MapAsyncUnordered,
  /// Aggregates of up to `BATCH_MAX` elements while the consumer is busy, then backpressure.
  Batch,
  /// Aggregates without a limit while the consumer is busy, and never backpressure.
  Conflate,
}

/// What a consumer has received.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Tally {
  /// Items that reached the consumer: elements or aggregates.
  pub items:    u64,
  /// Elements of the source in them.
  pub elements: u64,
  pub checksum: u64,
}

/// How a consumer takes an item in.
pub(super) type Absorb<T> = fn(Tally, T) -> Tally;

impl Tally {
  /// Takes in one element. The checksum depends on the order.
  pub fn append(self, value: u64) -> Self {
    let checksum = self.checksum.wrapping_mul(31).wrapping_add(value + 1);
    Self { items: self.items + 1, elements: self.elements + 1, checksum }
  }

  /// Takes in one element. The checksum does not depend on the order.
  pub fn add(self, value: u64) -> Self {
    Self { items: self.items + 1, elements: self.elements + 1, checksum: self.checksum.wrapping_add(value) }
  }

  pub fn append_slowly(self, value: u64) -> Self {
    let checksum = self.append(value).checksum;
    Self { items: self.items + 1, elements: self.elements + 1, checksum: work(checksum) }
  }

  /// Takes in one aggregate.
  pub fn merge_slowly(self, aggregate: Self) -> Self {
    black_box(work(aggregate.checksum));
    Self {
      items:    self.items + 1,
      elements: self.elements + aggregate.elements,
      checksum: self.checksum.wrapping_add(aggregate.checksum),
    }
  }
}

pub(super) fn scale(value: u64) -> u64 {
  black_box(value) * 3
}

pub(super) fn keep(value: &u64) -> bool {
  value.is_multiple_of(2)
}

/// Suspends once, then answers. The waker runs at once, so what is timed is the bookkeeping of the
/// stage and not a timer.
pub(super) async fn transform(value: u64) -> u64 {
  struct Suspend(bool);

  impl Future for Suspend {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
      if self.0 {
        return Poll::Ready(());
      }
      self.0 = true;
      context.waker().wake_by_ref();
      Poll::Pending
    }
  }

  Suspend(false).await;
  scale(value)
}

fn work(mut value: u64) -> u64 {
  for _ in 0..WORK_ROUNDS {
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
  }
  value
}

impl Workload {
  fn expected(self) -> Tally {
    let (elements, start) = (0..ELEMENTS, Tally::default());
    match self {
      | Self::LinearPipeline => elements.map(scale).filter(keep).fold(start, Tally::append),
      | Self::BoundedBackpressure => elements.fold(start, Tally::append_slowly),
      | Self::MapAsync => elements.map(scale).fold(start, Tally::append),
      | Self::MapAsyncUnordered => elements.map(scale).fold(start, Tally::add),
      | Self::Batch | Self::Conflate => elements.fold(start, Tally::add),
    }
  }

  /// Returns the check of what one run reported. It panics when an element was lost, repeated,
  /// changed or out of order, and when a rate-decoupling workload aggregated nothing or too much.
  pub fn check(self) -> impl Fn(Tally) {
    let expected = self.expected();
    let fewest = match self {
      | Self::Batch => ELEMENTS.div_ceil(BATCH_MAX.into()),
      | Self::Conflate => 1,
      | _ => expected.items,
    };
    let aggregates = matches!(self, Self::Batch | Self::Conflate);
    let most = if aggregates { ELEMENTS - 1 } else { expected.items };
    move |tally| {
      assert_eq!(tally, Tally { items: tally.items, ..expected }, "{self:?}");
      assert!((fewest..=most).contains(&tally.items), "{self:?}: {} items, not {fewest} to {most}", tally.items);
    }
  }
}

/// The producer's end of an open stream. Dropping it completes the stream.
pub(super) trait Inlet: Send {
  /// Hands over one element, for which there must be room.
  fn push(&self, value: u64);
}

pub(super) trait Backend {
  /// Returns what materializes and runs `workload` once. A run sends its tally to `done` and does
  /// not block the caller.
  fn prepare(&mut self, workload: Workload, done: Sender<Tally>) -> Box<dyn Fn()>;

  /// Materializes `count` streams that each take elements from a queue of `BUFFER`, send them to
  /// `seen`, fold them with [`Tally::append`], and send the tally to `done` once they complete.
  fn open(&mut self, count: usize, seen: Sender<u64>, done: Sender<Tally>) -> Vec<Box<dyn Inlet>>;

  fn shutdown(self: Box<Self>) {}
}

pub(super) fn await_reply<T>(receiver: &Receiver<T>, operation: &str) -> T {
  receiver.recv_timeout(TIMEOUT).unwrap_or_else(|error| panic!("{operation}: {error}"))
}
