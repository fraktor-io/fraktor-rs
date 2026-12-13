// SPDX-License-Identifier: Apache-2.0

//! A host as a bundle built before A2 defines it: what
//! `define_execution_host!(OldHost)` expanded to then, the host symbol
//! `__fraktor_actor_port_execution_host_v0_0_0` with its current signature,
//! and no marker and no deadline timer. It is written out by hand, since the
//! port's macro now also defines the marker. The host names every context
//! `OLD_CONTEXT`.

use fraktor_actor_port::{ExecutionHost, PanicPayload};

/// The context every caller is named by on this host.
use std::panic;
pub const OLD_CONTEXT: usize = 1003;

/// The host of a bundle built before A2.
pub struct OldHost;

impl ExecutionHost for OldHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(panic::AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(OLD_CONTEXT)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

const _: () = {
  #[export_name = "__fraktor_actor_port_execution_host_v0_0_0"]
  fn linked_execution_host() -> &'static dyn ExecutionHost {
    &OldHost
  }
};

/// A function in the same module as the symbol, which a binary calls to make
/// the linker take this crate's object before it looks for the host symbol
/// anywhere else.
#[inline(never)]
#[must_use]
pub fn pull_first() -> usize {
  OLD_CONTEXT
}
