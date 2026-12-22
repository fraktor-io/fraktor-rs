// SPDX-License-Identifier: Apache-2.0

use std::{
  env::{var, var_os},
  num::NonZeroUsize,
  time::Duration,
};

use criterion::{Bencher, BenchmarkId, Criterion, SamplingMode, Throughput};
use fraktor_actor_adaptor_tokio::TokioSpawner;
use tokio::runtime::{Builder, Runtime};

mod actix_backend;
mod fraktor_backend;
mod kameo_backend;
mod protocol;
mod ractor_backend;
mod scenarios;
mod xtra_backend;

use actix_backend::Actix;
use fraktor_backend::{Executor, FraktorClassic, FraktorTyped};
use kameo_backend::Kameo;
use protocol::Backend;
use ractor_backend::Ractor;
use scenarios::{
  burst, mpsc_contention, ping_pong, ping_pong_pairs, spawn_lifecycle, tell_throughput, ACTORS, MESSAGES, PAIR_ROUNDS,
  ROUNDS,
};
use xtra_backend::Xtra;

type BackendFactory = fn(&Runtime) -> Box<dyn Backend>;
type ThreadedBackendFactory = fn(&Runtime, NonZeroUsize) -> Box<dyn Backend>;
type Scenario = fn(&mut Bencher<'_>, &mut dyn Backend);

const BACKENDS: [(&str, BackendFactory); 8] = [
  ("fraktor_classic_std", |_| Box::new(FraktorClassic::new(Executor::ForkJoin(NonZeroUsize::MIN)))),
  ("fraktor_typed_std", |_| Box::new(FraktorTyped::new(Executor::ForkJoin(NonZeroUsize::MIN)))),
  ("fraktor_classic_tokio", |rt| Box::new(FraktorClassic::new(Executor::Tokio(TokioSpawner::new(rt.handle()))))),
  ("fraktor_typed_tokio", |rt| Box::new(FraktorTyped::new(Executor::Tokio(TokioSpawner::new(rt.handle()))))),
  ("actix", |_| Box::new(Actix::new(NonZeroUsize::MIN))),
  ("ractor", |rt| Box::new(Ractor(rt.handle().clone()))),
  ("kameo", |_| Box::new(Kameo)),
  ("xtra", |_| Box::new(Xtra)),
];

const SCENARIOS: [(&str, usize, Scenario); 4] = [
  ("ping_pong", ROUNDS, ping_pong),
  ("tell_throughput", MESSAGES, tell_throughput),
  ("mpsc_contention", MESSAGES, mpsc_contention),
  ("spawn_lifecycle", ACTORS, spawn_lifecycle),
];

/// The backends that `ACTOR_COMPARE_THREADS` runs on `n` threads: the
/// dispatcher's pool, the Tokio runtime's workers, or Actix's arbiters.
const THREADED_BACKENDS: [(&str, ThreadedBackendFactory); 6] = [
  ("fraktor_classic_thread_pool", |_, threads| Box::new(FraktorClassic::new(Executor::ThreadPool(threads)))),
  ("fraktor_classic_std", |_, threads| Box::new(FraktorClassic::new(Executor::ForkJoin(threads)))),
  ("fraktor_typed_std", |_, threads| Box::new(FraktorTyped::new(Executor::ForkJoin(threads)))),
  ("fraktor_classic_tokio", |rt, _| Box::new(FraktorClassic::new(Executor::Tokio(TokioSpawner::new(rt.handle()))))),
  ("actix", |_, threads| Box::new(Actix::new(threads))),
  ("ractor", |rt, _| Box::new(Ractor(rt.handle().clone()))),
];

const THREADED_SCENARIOS: [(&str, usize, Scenario); 9] = [
  ("ping_pong_threads", ROUNDS, ping_pong),
  ("mpsc_contention_threads", MESSAGES, mpsc_contention),
  ("ping_pong_64_pairs_threads", 64 * PAIR_ROUNDS, ping_pong_pairs::<64>),
  ("burst_8_actors_20us_threads", 8, burst::<8, 20>),
  ("burst_8_actors_100us_threads", 8, burst::<8, 100>),
  ("burst_16_actors_20us_threads", 16, burst::<16, 20>),
  ("burst_16_actors_100us_threads", 16, burst::<16, 100>),
  ("burst_64_actors_20us_threads", 64, burst::<64, 20>),
  ("burst_64_actors_0us_threads", 64, burst::<64, 0>),
];

fn tokio_runtime(name: &str, workers: NonZeroUsize) -> Runtime {
  Builder::new_multi_thread()
    .worker_threads(workers.get())
    .max_blocking_threads(1)
    .thread_name(name)
    .enable_time()
    .build()
    .expect("create Tokio runtime")
}

/// Reads `ACTOR_COMPARE_THREADS`, a comma-separated list of distinct thread
/// counts. A count given twice would register the same benchmark ID twice, so
/// it is refused before anything is measured.
fn thread_counts() -> Vec<NonZeroUsize> {
  let Ok(list) = var("ACTOR_COMPARE_THREADS") else {
    return Vec::new();
  };
  let counts: Vec<NonZeroUsize> = list
    .split(',')
    .map(|count| {
      count
        .trim()
        .parse()
        .unwrap_or_else(|error| panic!("ACTOR_COMPARE_THREADS: {count:?} is not a positive thread count: {error}"))
    })
    .collect();
  for (index, count) in counts.iter().enumerate() {
    assert!(
      !counts[..index].contains(count),
      "ACTOR_COMPARE_THREADS: the thread count {count} is given more than once"
    );
  }
  counts
}

fn bench_threaded(criterion: &mut Criterion, mut counts: Vec<NonZeroUsize>, reverse: bool) {
  let mut backends = THREADED_BACKENDS;
  if reverse {
    backends.reverse();
    counts.reverse();
  }
  for (name, elements, run) in THREADED_SCENARIOS {
    let mut group = criterion.benchmark_group(name);
    group.sampling_mode(SamplingMode::Flat).throughput(Throughput::Elements(elements as u64));
    for &threads in &counts {
      let runtime = tokio_runtime(&format!("compare-tokio-{threads}"), threads);
      for (label, init) in backends {
        let mut backend = None;
        group.bench_function(BenchmarkId::new(label, threads), |bencher| {
          run(bencher, backend.get_or_insert_with(|| init(&runtime, threads)).as_mut());
        });
        if let Some(backend) = backend {
          backend.shutdown();
        }
      }
    }
    group.finish();
  }
}

fn main() {
  let counts = thread_counts();
  let tokio_executor = tokio_runtime("compare-tokio", NonZeroUsize::MIN);
  let _entered = tokio_executor.enter();

  let mut criterion = Criterion::default()
    .sample_size(15)
    .warm_up_time(Duration::from_millis(500))
    .measurement_time(Duration::from_secs(1))
    .configure_from_args();
  let reverse = var_os("ACTOR_COMPARE_REVERSE").is_some();
  let mut backends = BACKENDS;
  if reverse {
    backends.reverse();
  }
  for (name, elements, run) in SCENARIOS {
    let mut group = criterion.benchmark_group(name);
    group.sampling_mode(SamplingMode::Flat).throughput(Throughput::Elements(elements as u64));
    for (label, init) in backends {
      let mut backend = None;
      group.bench_function(label, |bencher| {
        run(bencher, backend.get_or_insert_with(|| init(&tokio_executor)).as_mut());
      });
      if let Some(backend) = backend {
        backend.shutdown();
      }
    }
    group.finish();
  }
  bench_threaded(&mut criterion, counts, reverse);
  criterion.final_summary();
}
