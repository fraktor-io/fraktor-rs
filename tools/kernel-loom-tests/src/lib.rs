// SPDX-License-Identifier: Apache-2.0

//! The kernel's source, built as a library of its own, with models that loom
//! runs over every interleaving of their threads (#1264).
//!
//! The kernel reaches a lock only through the port's `LockFactory`, and a
//! blocking wait only through the execution host's signal. A model passes
//! [`LoomLockFactory`](loom_lock_factory::LoomLockFactory) and links a host
//! whose signals are loom's (`tests/`), so loom sees each lock and each wait.
//! It names the files whose atomics loom is to see as well ([`atomics`]).
//! Every other atomic, the kernel's spin locks and its `Arc` stay as they are:
//! loom does not switch threads at them (docs/design/issue-1264-loom-trial.md).

#![no_std]

extern crate alloc;
// The kernel's source names `portable_atomic`, and finds `atomics` there.
#[cfg(not(loom))]
extern crate plain_portable_atomic as portable_atomic;
#[cfg(loom)]
extern crate self as portable_atomic;
#[cfg(loom)]
extern crate std;

#[path = "kernel_src"]
#[allow(unfulfilled_lint_expectations, reason = "a model calls what the kernel itself does not call yet")]
mod kernel_crate {
  pub mod kernel;
}

pub use kernel_crate::kernel;

#[cfg(loom)]
pub mod atomics;
#[cfg(loom)]
pub mod bounded_wait;
#[cfg(loom)]
pub mod cell_frame;
#[cfg(loom)]
pub mod close_during_hand_over;
#[cfg(loom)]
pub mod custom_queue;
#[cfg(loom)]
pub mod default_queue;
#[cfg(loom)]
pub mod end_waits;
#[cfg(loom)]
pub mod explore;
#[cfg(loom)]
pub mod lend_cell;
#[cfg(loom)]
mod linked_mailbox;
#[cfg(loom)]
pub mod loom_lock_factory;
#[cfg(loom)]
pub mod loom_wait_signal;
#[cfg(loom)]
mod numbered_envelope;
#[cfg(loom)]
pub mod own_queue;
#[cfg(loom)]
pub mod quiet_host;
#[cfg(loom)]
pub mod reentrant_wait;
#[cfg(loom)]
pub mod set_once;
#[cfg(loom)]
pub mod shutdown_wake;
#[cfg(loom)]
pub mod start_hand_on;
#[cfg(loom)]
pub mod system_list;
#[cfg(loom)]
pub mod team_wake_up;
#[cfg(loom)]
pub mod wake_up;

#[cfg(loom)]
pub use atomics::{
  fence, AtomicBool, AtomicI32, AtomicI64, AtomicIsize, AtomicPtr, AtomicU32, AtomicU64, AtomicU8, AtomicUsize,
  Ordering,
};
