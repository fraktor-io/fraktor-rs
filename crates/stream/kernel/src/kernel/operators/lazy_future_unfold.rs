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

//! Lazy, future and resource stages (`LazySource.scala`, `Sinks.scala`,
//! `UnfoldResourceSourceAsync.scala`, `AggregateWithBoundary.scala`).

mod aggregate_with_boundary_stage;
mod detached_task;
mod eager_future_sink;
mod future_source;
mod lazy_source;
mod unfold_resource_source_async;

#[cfg(test)]
mod lazy_future_unfold_mbt_test;
#[cfg(test)]
#[path = "lazy_future_unfold_test.rs"]
mod tests;

pub use aggregate_with_boundary_stage::AggregateWithBoundaryStage;
pub(crate) use detached_task::DetachedTask;
pub use eager_future_sink::{EagerFutureSink, EagerInnerSink};
pub use future_source::FutureSource;
pub use lazy_source::{LazyInnerSource, LazySource};
pub use unfold_resource_source_async::UnfoldResourceSourceAsync;
