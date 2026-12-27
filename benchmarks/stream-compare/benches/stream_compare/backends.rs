// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use fraktor_actor_adaptor_tokio::TokioSpawner;
use tokio::runtime::{Builder, Runtime};

use super::{
  actix_backend::Actix,
  fraktor_backend::{Executor, FraktorStream},
  protocol::Backend,
  tokio_backend::TokioStreamFutures,
};

pub(super) type BackendFactory = fn(&Runtime) -> Box<dyn Backend>;

/// The implementations compared, each on one stream-processing worker.
pub(super) const BACKENDS: [(&str, BackendFactory); 4] = [
  ("fraktor_stream_std", |_| Box::new(FraktorStream::new(Executor::ForkJoin(NonZeroUsize::MIN)))),
  ("fraktor_stream_tokio", |rt| Box::new(FraktorStream::new(Executor::Tokio(TokioSpawner::new(rt.handle()))))),
  ("tokio_stream_futures", |rt| Box::new(TokioStreamFutures(rt.handle().clone()))),
  ("actix_stream_handler", |_| Box::new(Actix::new())),
];

pub(super) fn tokio_runtime(name: &str) -> Runtime {
  Builder::new_multi_thread()
    .worker_threads(1)
    .max_blocking_threads(1)
    .thread_name(name)
    .enable_time()
    .build()
    .expect("create Tokio runtime")
}
