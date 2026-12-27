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
//! [`AsyncCallback`](crate::kernel::stage::callback::AsyncCallback) when it is ready again
//! (`future.onComplete(holder)`).

mod failure_log;
pub mod map_async;
pub mod map_async_partitioned;
pub mod map_async_unordered;
mod scan_async_stage;
#[cfg(test)]
mod slot_lease_mbt_test;
mod stage_future;

#[cfg(test)]
#[path = "async_map_test.rs"]
mod tests;

use failure_log::FailureLog;
pub use scan_async_stage::ScanAsyncStage;
pub use stage_future::StageFuture;
use stage_future::{call_user, poll_user};
