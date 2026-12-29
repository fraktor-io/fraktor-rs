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

//! Scatter-gather-first-completed router: the routing logic, its per-message
//! routees, and the request and reply that track one delivery.
//!
//! Mirrors `org.apache.pekko.routing.ScatterGatherFirstCompletedRoutingLogic`
//! and `ScatterGatherFirstCompletedRoutees`
//! (`ScatterGatherFirstCompleted.scala`).

mod reply;
mod request;
mod routees;
mod scatter_gather_first_completed_routing_logic;

pub(crate) use reply::ScatterGatherReply;
pub(crate) use request::ScatterGatherRequest;
pub(crate) use routees::ScatterGatherRoutees;
pub use scatter_gather_first_completed_routing_logic::ScatterGatherFirstCompletedRoutingLogic;
