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

//! The `mapAsync` family (`Ops.scala:1321-1635`).
//!
//! `mapAsync` and `mapAsyncUnordered` poll the user's future once when the element arrives
//! (`future.value`), and the future's waker invokes the stage's
//! [`AsyncCallback`](crate::kernel::stage::AsyncCallback) when it is ready again
//! (`future.onComplete(holder)`).

mod failure_log;
mod map_async_holder;
mod map_async_partitioned_stage;
mod map_async_stage;
mod map_async_status;
mod map_async_unordered_stage;
mod map_async_unordered_status;
mod partition_order;
mod scan_async_stage;
mod stage_future;

#[cfg(test)]
#[path = "async_map_test.rs"]
mod tests;

pub(crate) use failure_log::FailureLog;
pub(crate) use map_async_holder::MapAsyncHolder;
pub use map_async_partitioned_stage::MapAsyncPartitionedStage;
pub use map_async_stage::MapAsyncStage;
pub use map_async_status::MapAsyncStatus;
pub use map_async_unordered_stage::MapAsyncUnorderedStage;
pub use map_async_unordered_status::MapAsyncUnorderedStatus;
pub use partition_order::PartitionOrder;
pub use scan_async_stage::ScanAsyncStage;
pub use stage_future::StageFuture;
