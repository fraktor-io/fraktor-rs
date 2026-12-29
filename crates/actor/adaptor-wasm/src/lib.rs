// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Single-threaded WebAssembly host adapter for `fraktor-actor-kernel` (#1712).
//!
//! Drives a classic `ActorSystem` with `ActorSystem::drive_async` on a
//! single-threaded browser or Node event loop through the kernel's existing
//! ports. The host owns every timer handle, keyed by a token this crate
//! allocates, and calls back into the module through exported functions.
//! [`HostWakeSignal`] waits on those timers, [`HostTaskSpawner`] runs each turn
//! in place and yields to the host, [`Driver`] polls the system's driver
//! whenever the host pumps it, and [`WasmExecutionHost`] provides the
//! single-threaded execution host linked by `fraktor-actor`.
//!
//! # Blocking waits
//!
//! The `blocking-api` feature of `fraktor-actor-kernel` and
//! `fraktor-actor-typed-kernel` turns on the standalone `AskPattern`, and with it
//! waits such as `await_result` and `try_await_result` with a non-zero limit.
//! **Never call a blocking wait on the browser main thread**, nor on any other
//! thread that pumps the [`Driver`]. The reply and the ask's own deadline both
//! need a later pump or timer callback of that same thread, so the wait can
//! never see either. [`WasmExecutionHost`] has no wait clock, so a wait on a
//! pending ask gives up at once: `try_await_result` returns
//! `AskError::WaitTimedOut` whatever its limit, and `await_result` panics. An
//! execution host with a wait clock would freeze the page until the limit.
//!
//! Start the ask, return to the host's event loop, and look at the ask between
//! pumps. The ask's deadline runs on the scheduler of the asked system, so a
//! host timer brings the module back for it. Read the result with a zero wait,
//! and only once the ask has completed (#3109):
//!
//! ```rust
//! use core::{task::Poll, time::Duration};
//!
//! use fraktor_actor_adaptor_wasm::Driver;
//! use fraktor_actor_kernel::kernel::{
//!   message::Message,
//!   pattern::{AskError, AskFuture},
//! };
//! # fraktor_actor_port::define_execution_host!(fraktor_actor_adaptor_wasm::WasmExecutionHost);
//!
//! /// Runs one pump the host was asked for, then looks at the ask.
//! pub fn pump(driver: &mut Driver, ask: &AskFuture) -> Poll<Result<Message, AskError>> {
//!   if driver.pump().is_pending() && !ask.is_completed() {
//!     return Poll::Pending;
//!   }
//!   // After a completed ask this returns its reply, `AskTimedOut` or `Failed`.
//!   // It never waits: an ask left open by a terminated system is `WaitTimedOut`.
//!   Poll::Ready(ask.try_await_result(Duration::ZERO))
//! }
//! ```
//!
//! The typed `TypedAskFuture` that `AskPattern::ask` returns has the same two
//! methods.
//!
//! `tools/wasm-browser-prototype` runs this pattern in Node and headless Chrome.

#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

mod driver;
mod host;
mod host_boundary;
mod host_task_join;
mod host_task_spawner;
mod host_wake_signal;
mod lock;
#[cfg(test)]
mod tests;
mod wasm_execution_host;

pub use driver::Driver;
pub use host::Host;
pub use host_boundary::HostBoundary;
pub use host_task_join::HostTaskJoin;
pub use host_task_spawner::HostTaskSpawner;
pub use host_wake_signal::HostWakeSignal;
pub use wasm_execution_host::WasmExecutionHost;

// Host callbacks, timer tokens and the pump assume the one thread a Wasm
// instance has without shared memory. Refuse a build that could run them on
// several threads instead of documenting the hazard.
#[cfg(target_feature = "atomics")]
compile_error!(
  "fraktor-actor-adaptor-wasm requires a single-threaded Wasm build: build without the `atomics` target feature"
);
