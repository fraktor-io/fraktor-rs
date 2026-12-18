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
//! process runs on, the timer of real-time deadlines, and the threads that run
//! the mailboxes of a dispatcher. This crate depends on the port alone and knows nothing of
//! the kernel; the crate that assembles the actor system (`fraktor-actor`)
//! wires them in (#931 S6b, #946).

#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod boundary;
pub mod condvar;
mod dead_letter;
mod deadline;
mod delivery_pool_decision;
pub mod dns;
mod host;
pub mod id;
mod process_user;
mod scheduler;
pub mod shutdown_hooks;
mod std_process_exit;
mod std_thread_factory;
mod supervision;
mod sync;
#[cfg(test)]
mod tests;
pub mod thread_pool;
mod time;

pub use boundary::ChannelBoundary;
pub use dead_letter::SenderThreadTrampoline;
pub use host::StdExecutionHost;
pub use process_user::user_name;
pub use scheduler::RevolverSchedulerDriver;
pub use std_process_exit::StdProcessExit;
pub use std_thread_factory::StdThreadFactory;
pub use supervision::UnwindCatcher;
pub use sync::StdLockFactory;
pub use time::SystemClock;
