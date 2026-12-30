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

//! Pure judgments of the operators that hold elements back or weigh them
//! (`OverflowStrategy.scala:34-98`, `Ops.scala:93-141`, `Ops.scala:798-850`,
//! `Ops.scala:951-1217`).

mod batch_budget;
mod batch_step;
mod buffer_overflow_action;
mod buffer_overflow_policy;
mod filter_step;
mod group_step;
mod group_weight;
mod held_batch;
mod overflow_strategy_kind;

#[cfg(test)]
#[path = "buffering_test.rs"]
mod tests;

pub use batch_budget::BatchBudget;
pub use batch_step::BatchStep;
pub use buffer_overflow_action::BufferOverflowAction;
pub use buffer_overflow_policy::BufferOverflowPolicy;
pub use filter_step::FilterStep;
pub use group_step::GroupStep;
pub use group_weight::GroupWeight;
pub use held_batch::HeldBatch;
pub use overflow_strategy_kind::OverflowStrategyKind;
