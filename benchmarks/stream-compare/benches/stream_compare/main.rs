// SPDX-License-Identifier: Apache-2.0

use std::{env::var_os, time::Duration};

use criterion::{Bencher, Criterion, SamplingMode, Throughput};

mod actix_backend;
mod backends;
#[expect(dead_code, reason = "only `resource_compare` holds idle streams")]
mod fraktor_backend;
mod pipelines;
#[expect(dead_code, reason = "only `resource_compare` holds idle streams")]
mod protocol;
#[expect(dead_code, reason = "only `resource_compare` holds idle streams")]
mod scenarios;
mod tokio_backend;

use backends::{tokio_runtime, BACKENDS};
use protocol::{Workload, ELEMENTS};
use scenarios::{run_workload, Repeat};

impl Repeat for Bencher<'_> {
  #[inline]
  fn repeat(&mut self, batch: impl FnMut()) {
    self.iter(batch);
  }
}

const SCENARIOS: [(&str, Workload); 6] = [
  ("linear_pipeline", Workload::LinearPipeline),
  ("bounded_backpressure", Workload::BoundedBackpressure),
  ("map_async", Workload::MapAsync),
  ("map_async_unordered", Workload::MapAsyncUnordered),
  ("batch", Workload::Batch),
  ("conflate", Workload::Conflate),
];

fn main() {
  let runtime = tokio_runtime("compare-tokio");
  let mut criterion = Criterion::default()
    .sample_size(15)
    .warm_up_time(Duration::from_millis(500))
    .measurement_time(Duration::from_secs(1))
    .configure_from_args();
  let mut backends = BACKENDS;
  if var_os("STREAM_COMPARE_REVERSE").is_some() {
    backends.reverse();
  }
  for (name, workload) in SCENARIOS {
    let mut group = criterion.benchmark_group(name);
    group.sampling_mode(SamplingMode::Flat).throughput(Throughput::Elements(ELEMENTS));
    for (label, init) in backends {
      let mut backend = None;
      group.bench_function(label, |bencher| {
        run_workload(bencher, backend.get_or_insert_with(|| init(&runtime)).as_mut(), workload);
      });
      if let Some(backend) = backend {
        backend.shutdown();
      }
    }
    group.finish();
  }
  criterion.final_summary();
}
