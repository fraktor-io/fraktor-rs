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

//! Futures that run to their end, whoever waits for them.
//!
//! A Scala `Future` runs on its execution context from the moment it is made,
//! and whoever waits for it may go: the call timeout of a circuit breaker ends
//! the promise of the caller and leaves the body running
//! (`CircuitBreaker.scala:804-857`), and a plugin actor starts the futures of its
//! store on `context.dispatcher` (`AsyncWriteJournal.scala:80-99`). A Rust future
//! ends where its owner drops it. [`DetachedFuture`] stands for the Scala one: a
//! dispatcher owns the work, and the caller holds the outcome only.

mod detached_future;
#[cfg(test)]
mod detached_future_mbt_test;
mod detached_outcome;
mod detached_run;
mod hand_over;
mod outcome_callback;

pub use detached_future::DetachedFuture;
