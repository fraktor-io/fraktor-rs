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

//! The standard library's implementations of the ports of the actor kernel.
//!
//! Each type here implements a port of `fraktor-actor-port`: waiting and
//! waking, clocks, locks, catching a panic, carrying values, the host the
//! process runs on, and the threads that run the mailboxes of a dispatcher.
//! This crate depends on the port alone and knows nothing of the kernel; the
//! crate that assembles the actor system (`fraktor-actor`) wires them in
//! (#931 S6b, #946).

#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

pub mod affinity_pool;
mod channel_boundary;
pub mod condvar;
pub mod dns;
mod drop_one_by_one;
#[cfg(test)]
mod drop_one_by_one_mbt_test;
pub mod id;
pub mod io;
mod miniz_gzip_inflater;
mod process_user;
mod retry_jitter;
mod revolver_scheduler_driver;
mod sender_thread_trampoline;
pub mod shutdown_hooks;
mod std_execution_host;
mod std_lock_factory;
mod std_process_exit;
mod std_thread_spawner;
mod system_clock;
#[cfg(test)]
mod tests;
mod thread_numbers;
pub mod thread_pool;
#[cfg(feature = "tracing")]
pub mod tracing_callsites;
mod unwind_catcher;

pub use channel_boundary::ChannelBoundary;
pub use miniz_gzip_inflater::MinizGzipInflater;
pub use process_user::user_name;
pub use retry_jitter::seed_retry_jitter;
pub use revolver_scheduler_driver::RevolverSchedulerDriver;
pub use sender_thread_trampoline::SenderThreadTrampoline;
pub use std_execution_host::StdExecutionHost;
pub use std_lock_factory::StdLockFactory;
pub use std_process_exit::StdProcessExit;
pub use std_thread_spawner::StdThreadSpawner;
pub use system_clock::SystemClock;
pub use unwind_catcher::UnwindCatcher;
