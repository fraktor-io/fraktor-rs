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

//! Message routing logic, routees, and pool router primitives.
//!
//! Mirrors the core types of `org.apache.pekko.routing`.

mod ask_timeout_exception;
mod balancing_routing_logic;
pub mod broadcast;
mod broadcast_envelope;
mod broadcast_routing_logic;
mod consistent_hash;
pub mod consistent_hashing;
mod custom_routee;
mod default_optimal_size_exploring_resizer;
pub mod management;
mod murmur_hash;
mod optimal_size_exploring_resizer;
mod random_routing_logic;
mod resize_record;
mod resizer;
mod round_robin_routing_logic;
pub(crate) mod routed_endpoint;
mod routee;
mod router;
pub mod router_config;
mod router_delivery_error;
mod routing_logic;
pub mod scatter_gather;
pub mod selection;
mod smallest_mailbox_routing_logic;
pub mod tail_chopping;
mod timeout_exception;
mod under_utilization_streak;

pub use ask_timeout_exception::AskTimeoutException;
pub use balancing_routing_logic::BalancingRoutingLogic;
pub use broadcast_envelope::Broadcast;
pub use broadcast_routing_logic::BroadcastRoutingLogic;
pub use consistent_hash::ConsistentHash;
pub use custom_routee::CustomRoutee;
pub use default_optimal_size_exploring_resizer::DefaultOptimalSizeExploringResizer;
pub use murmur_hash::MurmurHash;
pub use optimal_size_exploring_resizer::OptimalSizeExploringResizer;
pub use random_routing_logic::RandomRoutingLogic;
pub use resize_record::ResizeRecord;
pub use resizer::Resizer;
pub use round_robin_routing_logic::RoundRobinRoutingLogic;
pub use routee::Routee;
pub use router::Router;
pub use router_delivery_error::RouterDeliveryError;
pub use routing_logic::RoutingLogic;
pub use smallest_mailbox_routing_logic::SmallestMailboxRoutingLogic;
pub use timeout_exception::TimeoutException;
pub use under_utilization_streak::UnderUtilizationStreak;
