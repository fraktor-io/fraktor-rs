// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use fraktor_actor_adaptor_tokio::TokioSpawner;
use tokio::runtime::{Builder, Runtime};

use super::{
  actix_backend::Actix,
  fraktor_backend::{Executor, FraktorClassic, FraktorTyped},
  kameo_backend::Kameo,
  protocol::Backend,
  ractor_backend::Ractor,
  xtra_backend::Xtra,
};

pub(super) type BackendFactory = fn(&Runtime) -> Box<dyn Backend>;

/// The implementations compared by default, each on one actor-processing worker.
pub(super) const BACKENDS: [(&str, BackendFactory); 8] = [
  ("fraktor_classic_std", |_| Box::new(FraktorClassic::new(Executor::ForkJoin(NonZeroUsize::MIN)))),
  ("fraktor_typed_std", |_| Box::new(FraktorTyped::new(Executor::ForkJoin(NonZeroUsize::MIN)))),
  ("fraktor_classic_tokio", |rt| Box::new(FraktorClassic::new(Executor::Tokio(TokioSpawner::new(rt.handle()))))),
  ("fraktor_typed_tokio", |rt| Box::new(FraktorTyped::new(Executor::Tokio(TokioSpawner::new(rt.handle()))))),
  ("actix", |_| Box::new(Actix::new(NonZeroUsize::MIN))),
  ("ractor", |rt| Box::new(Ractor(rt.handle().clone()))),
  ("kameo", |_| Box::new(Kameo)),
  ("xtra", |_| Box::new(Xtra)),
];

pub(super) fn tokio_runtime(name: &str, workers: NonZeroUsize) -> Runtime {
  Builder::new_multi_thread()
    .worker_threads(workers.get())
    .max_blocking_threads(1)
    .thread_name(name)
    .enable_time()
    .build()
    .expect("create Tokio runtime")
}
