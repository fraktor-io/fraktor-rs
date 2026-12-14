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

//! The routing logics and the pool behavior behind [`crate::routing::Routers`].
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.routing`.

mod broadcast_predicate;
mod consistent_hashing_logic;
mod group_router_impl;
mod initial_group_router_impl;
mod pool_router_impl;
mod random_logic;
mod round_robin_logic;
mod routing_logic;
mod routing_logic_loan;

pub(crate) use broadcast_predicate::BroadcastPredicate;
pub use consistent_hashing_logic::ConsistentHashingLogic;
pub(crate) use group_router_impl::GroupRouterImpl;
pub(crate) use initial_group_router_impl::InitialGroupRouterImpl;
pub(crate) use pool_router_impl::PoolRouterImpl;
pub use random_logic::RandomLogic;
pub use round_robin_logic::RoundRobinLogic;
pub use routing_logic::RoutingLogic;
pub(crate) use routing_logic_loan::RoutingLogicLoan;
