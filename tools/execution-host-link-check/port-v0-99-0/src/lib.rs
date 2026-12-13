// SPDX-License-Identifier: Apache-2.0

//! The execution host and the deadline timer of the port at version 0.99.0:
//! the same as `crates/fraktor-actor-port/src/host.rs` and `deadline.rs`,
//! with the version in the symbols' names changed.

#![no_std]

extern crate alloc;

use alloc::boxed::Box;
use core::any::Any;
use core::time::Duration;

/// The value a panic carries.
pub type PanicPayload = Box<dyn Any + Send>;

/// What the process can do for the kernel.
pub trait ExecutionHost: Send + Sync {
  /// Runs `body` once, and returns the payload when it unwinds.
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>;

  /// Raises `payload` as a panic.
  fn resume(&self, payload: PanicPayload) -> !;

  /// Names the execution context of the caller.
  fn context_id(&self) -> Option<usize>;

  /// Draws a random number that differs from one process to the next.
  fn random_u64(&self) -> u64;
}

/// A delivery a decision hands back, or what stops a decision.
pub type DeadlineJob = Box<dyn FnOnce() + Send>;

/// What a deadline timer runs at the deadline.
pub type DeadlineDecision = Box<dyn FnOnce() -> Option<DeadlineJob> + Send>;

/// A timer that runs a decision at a deadline in real time.
pub trait DeadlineTimer: Send + Sync {
  /// Runs `decide` once, `delay` from now, and returns what stops it.
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob;
}

/// Defines the host, and with `deadlines` the deadline timer, the final
/// binary links, under this version's names.
#[doc(hidden)]
#[macro_export]
macro_rules! define_execution_host {
  (@provider $host:expr, { $($deadline:item)* }) => {
    const _: () = {
      static PROVIDER: u8 = 0;

      #[export_name = "__fraktor_actor_port_execution_host_v0_99_0"]
      fn linked_execution_host() -> &'static dyn $crate::ExecutionHost {
        &$host
      }

      #[export_name = "__fraktor_actor_port_execution_host_provider_v0_99_0"]
      fn linked_execution_host_provider() -> &'static u8 {
        &PROVIDER
      }

      $($deadline)*
    };
  };
  ($host:expr, deadlines) => {
    $crate::define_execution_host!(@provider $host, {
      #[export_name = "__fraktor_actor_port_deadline_timer_v0_99_0"]
      fn linked_deadline_timer() -> (&'static u8, &'static dyn $crate::DeadlineTimer) {
        (&PROVIDER, &$host)
      }
    });
  };
  ($host:expr) => {
    $crate::define_execution_host!(@provider $host, {});
  };
}
