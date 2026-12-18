// SPDX-License-Identifier: Apache-2.0
//! Drives a classic `ActorSystem` with `ActorSystem::drive_async` on a
//! single-threaded browser Wasm host (#765), through the kernel's existing
//! ports and no new kernel API.
//!
//! The host is JavaScript on one thread. It owns every `setTimeout` handle,
//! keyed by a token this crate allocates, and calls back into the module
//! through exported functions. [`HostWakeSignal`] waits on those timers,
//! [`HostTaskSpawner`] runs each turn in place and yields to the host, and
//! [`Driver`] polls the system's driver whenever the host pumps it.

// Host callbacks, timer tokens and the pump assume the one thread a Wasm
// instance has without shared memory. Refuse a build that could run them on
// several threads instead of documenting the hazard.
#[cfg(target_feature = "atomics")]
compile_error!(
  "wasm-browser-prototype requires a single-threaded Wasm build: build without the `atomics` target feature"
);

mod boundary;
mod driver;
mod execution_host;
mod host;
mod instance_slot;
mod lock;
pub mod ping;
mod signal;
mod spawner;
#[cfg(target_arch = "wasm32")]
mod wasm;

pub use boundary::HostBoundary;
pub use driver::Driver;
pub use host::Host;
pub use instance_slot::{Entry, InstanceSlot, Phase, Pumped, Refused};
pub use signal::HostWakeSignal;
pub use spawner::{HostTaskJoin, HostTaskSpawner};
