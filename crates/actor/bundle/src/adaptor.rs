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

//! Standard-library backed implementations.
//!
//! The implementations of the ports live in `fraktor-actor-adaptor-std`,
//! which knows nothing of the kernel; this module holds the parts that need
//! the kernel's types (#931 S6b, #946).

mod channel_boundary;
mod manual_runtime_setup;
#[cfg(feature = "tokio")]
mod spawned_actor_system;
mod std_dispatcher_prerequisites;
mod std_runtime_setup;
#[cfg(feature = "tokio")]
mod tokio_boundary;
#[cfg(feature = "tokio")]
mod tokio_execution_host;
#[cfg(feature = "tokio")]
mod tokio_runtime_setup;
#[cfg(feature = "tracing")]
mod tracing_logger;
mod wait_driver;

pub use channel_boundary::ChannelBoundary;
pub use manual_runtime_setup::ManualRuntimeSetup;
#[cfg(feature = "tokio")]
pub use spawned_actor_system::{spawn_system, SpawnedActorSystem};
pub use std_dispatcher_prerequisites::std_dispatcher_prerequisites;
pub use std_runtime_setup::StdRuntimeSetup;
#[cfg(feature = "tokio")]
pub(crate) use tokio_execution_host::TokioExecutionHost;
#[cfg(feature = "tokio")]
pub use tokio_runtime_setup::TokioRuntimeSetup;
#[cfg(feature = "tracing")]
pub use tracing_logger::TracingLogger;
pub use wait_driver::attach_wait_driver;
