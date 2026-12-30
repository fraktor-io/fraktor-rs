// SPDX-License-Identifier: Apache-2.0

//! Starts an actor system of the real kernel crate, built with blocking-api,
//! on a host this binary defines (#950). It prints the name of the system it
//! started as `start.system`, which check.py reads.

use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::{ExecutionHost, PanicPayload};

/// The host of this binary: it catches with `catch_unwind` and names every
/// caller by one context.
use fraktor_actor_port::define_execution_host;
use std::panic;
struct OwnHost;

impl ExecutionHost for OwnHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(panic::AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

define_execution_host!(OwnHost);

/// A boundary that supplies the clock of the platform.
struct ClockBoundary;

impl ShardBoundary for ClockBoundary {
  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

fn main() {
  let system = ActorSystem::new("RealKernel", Arc::new(ClockBoundary));
  println!("start.system={}", system.name());
}
