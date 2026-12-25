// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The affinity thread pool executor (`affinity-pool-executor`), matching
//! Apache Pekko v2.0.0's `org.apache.pekko.dispatch.affinity.AffinityPool`
//! (`AffinityPool.scala`, `AbstractDispatcher.scala:423-424`,
//! `reference.conf:402-472`).

mod affinity_pool_config;
mod affinity_pool_executor;
mod affinity_pool_executor_factory;
mod fair_distribution_hash_cache;
mod idle_strategy;
mod pool_state;
mod queue_selector;
mod rejection_handler;
mod throw_on_overflow_rejection_handler;
mod worker_queue;

pub use affinity_pool_config::AffinityPoolConfig;
pub use affinity_pool_executor::AffinityPoolExecutor;
pub use affinity_pool_executor_factory::AffinityPoolExecutorFactory;
pub use fair_distribution_hash_cache::FairDistributionHashCache;
pub use queue_selector::QueueSelector;
pub use rejection_handler::RejectionHandler;
pub use throw_on_overflow_rejection_handler::ThrowOnOverflowRejectionHandler;
