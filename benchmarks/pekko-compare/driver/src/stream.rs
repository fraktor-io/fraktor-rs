// SPDX-License-Identifier: Apache-2.0
//! The workloads, the checks and the fraktor backend of `benchmarks/stream-compare`. Its modules have
//! the names of those of `benchmarks/actor-compare`, so they are children of this one.

use std::num::NonZeroUsize;

#[path = "../../../stream-compare/benches/stream_compare/fraktor_backend.rs"]
#[expect(dead_code, reason = "only the std executor of the default dispatcher is measured")]
mod fraktor_backend;
#[path = "../../../stream-compare/benches/stream_compare/protocol.rs"]
mod protocol;
#[path = "../../../stream-compare/benches/stream_compare/scenarios.rs"]
mod scenarios;

use fraktor_backend::{Executor, FraktorStream};
use protocol::{Backend, Workload};

use super::scenarios::Repeat;

struct Batches<'a, R>(&'a mut R);

impl<R: Repeat> scenarios::Repeat for Batches<'_, R> {
  fn repeat(&mut self, batch: impl FnMut()) {
    self.0.repeat(batch);
  }
}

fn workload(name: &str) -> Option<Workload> {
  Some(match name {
    | "linear_pipeline" => Workload::LinearPipeline,
    | "bounded_backpressure" => Workload::BoundedBackpressure,
    | "map_async" => Workload::MapAsync,
    | "map_async_unordered" => Workload::MapAsyncUnordered,
    | "batch" => Workload::Batch,
    | "conflate" => Workload::Conflate,
    | _ => return None,
  })
}

/// The streams of `fraktor-rs` on one thread.
pub(super) struct Streams(Box<FraktorStream>);

impl Streams {
  pub fn new() -> Self {
    Self(Box::new(FraktorStream::new(Executor::ForkJoin(NonZeroUsize::MIN))))
  }

  /// Runs the workload `name`, or returns `None` when there is none of that name.
  pub fn run(&mut self, name: &str, batches: &mut impl Repeat) -> Option<()> {
    scenarios::run_workload(&mut Batches(batches), self.0.as_mut(), workload(name)?);
    Some(())
  }

  pub fn hold(&mut self, count: usize, holding: impl FnOnce()) {
    scenarios::hold_streams(self.0.as_mut(), count, holding);
  }

  pub fn shutdown(self) {
    self.0.shutdown();
  }
}

#[cfg(test)]
#[path = "stream_test.rs"]
mod tests;
