// SPDX-License-Identifier: Apache-2.0
//! The execution host the module links: one execution context, no blocking.

use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};

struct HostExecution;

impl ExecutionHost for HostExecution {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  #[cfg(target_arch = "wasm32")]
  fn random_u64(&self) -> u64 {
    crate::wasm::random_u64()
  }

  /// Native builds, such as the replay tests, draw from the standard
  /// library's per-process random hash keys.
  #[cfg(not(target_arch = "wasm32"))]
  fn random_u64(&self) -> u64 {
    use std::hash::{BuildHasher, RandomState};
    RandomState::new().hash_one(0_u8)
  }
}

// Without `blocking-api` the kernel asks for no deadline timer.
define_execution_host!(HostExecution);
