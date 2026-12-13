// SPDX-License-Identifier: Apache-2.0

//! The standard library's execution host: catches with `catch_unwind`,
//! raises with `resume_unwind`, and names each thread.

use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(feature = "port-v0-99-0"))]
use fraktor_actor_port as port;
#[cfg(feature = "port-v0-99-0")]
use port_v0_99_0 as port;

use port::{ExecutionHost, PanicPayload};

/// The host of a build on the standard library.
use std::thread_local;
pub struct StdExecutionHost;

static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
  static CONTEXT: usize = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
}

impl ExecutionHost for StdExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.with(|id| *id))
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

#[cfg(feature = "execution-host")]
port::define_execution_host!(StdExecutionHost);
