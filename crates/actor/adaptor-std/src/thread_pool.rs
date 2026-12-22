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

//! The thread pool that runs the mailboxes of a dispatcher, its factory, and
//! the size of the pool scaled by the number of processors.

mod config;
mod thread_pool_executor;
mod thread_pool_executor_factory;

pub use config::scaled_pool_size;
pub use thread_pool_executor::ThreadPoolExecutor;
pub use thread_pool_executor_factory::ThreadPoolExecutorFactory;
