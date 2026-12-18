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

//! The messages that manage a router's routees.
//!
//! Mirrors `org.apache.pekko.routing.RouterManagementMesssage` and its
//! subtypes `GetRoutees`, `Routees`, `AddRoutee`, `RemoveRoutee` and
//! `AdjustPoolSize` (`RouterConfig.scala`).

mod add_routee;
mod adjust_pool_size;
mod get_routees;
mod remove_routee;
mod routees;

pub use add_routee::AddRoutee;
pub use adjust_pool_size::AdjustPoolSize;
pub use get_routees::GetRoutees;
pub use remove_routee::RemoveRoutee;
pub use routees::Routees;
