// SPDX-License-Identifier: Apache-2.0

//! The execution host of the models in which nothing waits.

use alloc::boxed::Box;
use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_port::{ExecutionHost, PanicPayload, WakeSignal};

/// A host for models that neither wait on a signal nor read the clock. It
/// names no context.
pub struct QuietHost;

impl ExecutionHost for QuietHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    None
  }
}
