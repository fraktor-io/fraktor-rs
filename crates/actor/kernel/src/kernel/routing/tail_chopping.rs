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

//! Tail-chopping router: the routing logic, its per-message routees, and the
//! request, reply, and state that track one delivery.
//!
//! Mirrors `org.apache.pekko.routing.TailChoppingRoutingLogic` and
//! `TailChoppingRoutees` (`TailChopping.scala`).

mod dispatched_routing_logic;
mod reply;
mod request;
mod routees;
mod routing_logic;
mod state;

pub(crate) use dispatched_routing_logic::DispatchedTailChoppingRoutingLogic;
pub(crate) use reply::TailChoppingReply;
pub(crate) use request::TailChoppingRequest;
pub(crate) use routees::TailChoppingRoutees;
pub use routing_logic::TailChoppingRoutingLogic;
pub(crate) use state::TailChoppingState;
