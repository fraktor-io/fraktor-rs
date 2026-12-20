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

#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

mod driver;
mod host;
mod host_boundary;
mod host_task_join;
mod host_task_spawner;
mod host_wake_signal;
mod lock;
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
