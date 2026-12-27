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

//! The controller of a multi-node test and the barriers at which its nodes meet
//! (`multi-node-testkit`, `org.apache.pekko.remote.testconductor`).

pub mod barrier;
mod barrier_domain;
pub mod controller;
pub mod fault;
pub mod messages;
mod role_name;
mod test_conductor_settings;

pub use role_name::RoleName;
pub use test_conductor_settings::TestConductorSettings;
