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

//! The fork-join and thread pool executors that run the mailboxes of a
//! dispatcher, their factories, and the size of a pool scaled by the number of
//! processors.

mod config;
mod fork_join_config;
mod fork_join_decision;
mod fork_join_executor;
mod fork_join_executor_factory;
mod fork_join_state;
mod look_decision;
mod managed_blocking;
mod pool_gate;
mod submit_decision;
mod task_queue;
mod task_queues;
mod thread_pool_config;
mod thread_pool_decision;
mod thread_pool_executor;
mod thread_pool_executor_factory;
mod thread_pool_state;
mod worker_loop;

pub use config::scaled_pool_size;
pub use fork_join_config::ForkJoinConfig;
pub use fork_join_executor::ForkJoinExecutor;
pub use fork_join_executor_factory::ForkJoinExecutorFactory;
pub use managed_blocking::blocking;
pub use thread_pool_config::ThreadPoolConfig;
pub use thread_pool_executor::ThreadPoolExecutor;
pub use thread_pool_executor_factory::ThreadPoolExecutorFactory;
pub(crate) use worker_loop::{discard, report_uncaught};
