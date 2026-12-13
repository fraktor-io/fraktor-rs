// SPDX-License-Identifier: Apache-2.0

//! The kernel's source, built as a library of its own, with models that loom
//! runs over every interleaving of their threads (#1264).
//!
//! The kernel reaches a lock only through the port's `LockFactory`, and a
//! blocking wait only through the execution host's signal. A model passes
//! [`LoomLockFactory`](loom_lock_factory::LoomLockFactory) and links a host
//! whose signals are loom's (`tests/`), so loom sees each lock and each wait.
//! The kernel's spin locks, atomics and `Arc` that do not go through the port
//! stay as they are: loom does not switch threads at them
//! (docs/design/issue-1264-loom-trial.md).

#![no_std]

extern crate alloc;
#[cfg(loom)]
extern crate std;

#[path = "kernel_src"]
mod kernel_crate {
  pub mod kernel;
}

pub use kernel_crate::kernel;

#[cfg(loom)]
pub mod bounded_wait;
#[cfg(loom)]
pub mod loom_lock_factory;
#[cfg(loom)]
pub mod shutdown_wake;
