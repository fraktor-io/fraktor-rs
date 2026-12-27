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

//! Pure decisions of `AsyncCallback` and the `mapAsync` family
//! (`GraphStage.scala:1433-1530`, `Ops.scala:1321-1635`).

mod async_callback_phase;
mod async_invoke_decision;
mod directive_cache;
mod head_slot;
mod in_flight_budget;
mod map_async_parallelism;
mod map_async_parallelism_error;
mod ordered_emit_decision;
mod slot_tenancy;

#[cfg(test)]
#[path = "async_slots_test.rs"]
mod tests;

pub use async_callback_phase::AsyncCallbackPhase;
pub use async_invoke_decision::AsyncInvokeDecision;
pub use directive_cache::DirectiveCache;
pub use head_slot::HeadSlot;
pub use in_flight_budget::InFlightBudget;
pub use map_async_parallelism::MapAsyncParallelism;
pub use map_async_parallelism_error::MapAsyncParallelismError;
pub use ordered_emit_decision::OrderedEmitDecision;
pub use slot_tenancy::SlotTenancy;
