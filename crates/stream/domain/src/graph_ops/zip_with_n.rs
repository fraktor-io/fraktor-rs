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

//! Decisions of `ZipWithN` about its rows (`Graph.scala:1293-1362`).

mod zip_demand;
mod zip_follow_up;

pub use zip_demand::ZipDemand;
pub use zip_follow_up::ZipFollowUp;

#[cfg(test)]
#[path = "zip_with_n_test.rs"]
mod tests;
