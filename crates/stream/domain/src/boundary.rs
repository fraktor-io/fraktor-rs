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

//! Pure island boundary demand and input buffer capacity judgments (#1884).

mod boundary_demand;
mod boundary_demand_error;
mod boundary_subscriber;
mod input_buffer_budget;
mod input_buffer_config;
mod input_buffer_error;
mod output_batch_flush_kind;
mod output_batch_policy;
pub mod virtual_processor;

#[cfg(test)]
#[path = "boundary_test.rs"]
mod tests;

pub use boundary_demand::BoundaryDemand;
pub use boundary_demand_error::BoundaryDemandError;
pub use boundary_subscriber::BoundarySubscriber;
pub use input_buffer_budget::InputBufferBudget;
pub use input_buffer_config::InputBufferConfig;
pub use input_buffer_error::InputBufferError;
pub use output_batch_flush_kind::OutputBatchFlushKind;
pub use output_batch_policy::OutputBatchPolicy;
