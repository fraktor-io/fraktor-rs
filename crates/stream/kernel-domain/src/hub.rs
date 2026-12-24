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

//! Pure judgments of the stream hubs (`Hub.scala`, #2470, #2471).

mod demand_signal;
mod partition_admission;
mod partition_intake;
mod partition_route;
mod producer_demand;

pub use demand_signal::DemandSignal;
pub use partition_admission::PartitionAdmission;
pub use partition_intake::PartitionIntake;
pub use partition_route::PartitionRoute;
pub use producer_demand::ProducerDemand;

#[cfg(test)]
#[path = "hub_test.rs"]
mod tests;
