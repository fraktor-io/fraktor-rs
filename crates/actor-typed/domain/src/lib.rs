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

//! The value objects and side-effect-free judgments of the typed actors.
//!
//! The typed adapter keeps the behaviors, the context and the kernel
//! actor, and uses this crate to decide how to update their state.
//! Charon and Aeneas extract the decision functions for Lean.

#![no_std]
#![deny(
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

extern crate alloc;

mod chunk_collection;
mod delivery_arrival;
mod delivery_chunk;
mod delivery_demand;
mod delivery_stash;
mod delivery_window;
mod durable_queue_attempt;
mod durable_queue_progress;
mod work_pulling_request;
mod work_pulling_route;
mod work_pulling_worker;

pub mod behavior;
pub mod eventstream;
pub mod props;
pub mod receptionist;
pub mod routing;
pub mod supervision;
pub mod timer;

pub use chunk_collection::ChunkCollection;
pub use delivery_arrival::DeliveryArrival;
pub use delivery_chunk::DeliveryChunk;
pub use delivery_demand::DeliveryDemand;
pub use delivery_stash::DeliveryStash;
pub use delivery_window::DeliveryWindow;
pub use durable_queue_attempt::DurableQueueAttempt;
pub use durable_queue_progress::DurableQueueProgress;
pub use work_pulling_request::WorkPullingRequest;
pub use work_pulling_route::WorkPullingRoute;
pub use work_pulling_worker::WorkPullingWorker;
