// SPDX-License-Identifier: Apache-2.0

//! Host A of the deadline link controls: `define_execution_host!(HostOnly)`
//! defines the host and no deadline timer. The host names every context
//! `HOST_ONLY_CONTEXT`.

use fraktor_actor_port as port;
use port::{ExecutionHost, PanicPayload};

/// The context every caller is named by on this host.
use std::panic;
pub const HOST_ONLY_CONTEXT: usize = 1002;

/// A host without a deadline timer.
pub struct HostOnly;

impl ExecutionHost for HostOnly {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(panic::AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(HOST_ONLY_CONTEXT)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

port::define_execution_host!(HostOnly);

/// A function in the same module as the symbols, which a binary calls to
/// make the linker take this crate's object before it looks for the host
/// symbol anywhere else (control (ii), host A pulled first).
#[inline(never)]
#[must_use]
pub fn pull_first() -> usize {
  HOST_ONLY_CONTEXT
}
