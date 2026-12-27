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

//! Tokio's implementations of the ports of the actor kernel.
//!
//! Each type here implements a port of `fraktor-actor-port` with the
//! primitives of tokio: carrying values, waking a waiting caller, the clock,
//! and the task that moves a scheduler's wheel. This crate depends on the port
//! alone and knows nothing of the kernel, nor does it drive the kernel
//! (#931 S11, #951).
//!
//! The ports are synchronous (design D8): `poll_within` and `wait` block the
//! calling thread. Call them from a thread of your own, or from
//! `tokio::task::spawn_blocking`, never from a worker thread of the runtime.
//! They need no runtime to run.

#![deny(missing_docs, clippy::missing_safety_doc, clippy::missing_errors_doc, clippy::missing_panics_doc)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

pub mod dispatcher;
#[cfg(test)]
mod tests;
mod tokio_channel;
mod tokio_clock;
mod tokio_signal;
mod tokio_spawner;
mod tokio_tick_driver;
mod wait;

pub use tokio_channel::TokioChannel;
pub use tokio_clock::TokioClock;
pub use tokio_signal::TokioSignal;
pub use tokio_spawner::TokioSpawner;
pub use tokio_tick_driver::TokioTickDriver;
