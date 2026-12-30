// SPDX-License-Identifier: Apache-2.0
//! Drives an `ActorSystem` cooperatively on a single-threaded browser Wasm
//! host (#765).
//!
//! The reusable single-threaded adapter (`Host`, `HostBoundary`,
//! `HostWakeSignal`, `HostTaskSpawner`, `WasmRuntimeSetup`, `WasmPump`, and
//! `WasmExecutionHost`) lives in `fraktor-actor-adaptor-wasm` (#1712). This
//! crate keeps only [`InstanceSlot`], the `env` import/export bindings, the
//! `#765` ping scenario, and the typed asks of `#3109`.

// Link the `fraktor-actor` bundle (`wasm` feature) so the binary gets its
// single `ExecutionHost` definition (`WasmExecutionHost`, #999, #1712).
extern crate fraktor_actor as _;

pub mod ask;
mod instance_slot;
mod lock;
pub mod ping;
#[cfg(target_arch = "wasm32")]
mod wasm;

pub use fraktor_actor_adaptor_wasm::{
  Host, HostBoundary, HostTaskJoin, HostTaskSpawner, HostWakeSignal, WasmPump, WasmRuntimeSetup,
};
pub use instance_slot::{Entry, InstanceSlot, Phase, Pumped, Refused};
