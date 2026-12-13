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

mod add_routee;
mod adjust_pool_size;
mod ask_timeout_exception;
mod balancing_routing_logic;
pub mod broadcast;
mod broadcast_envelope;
mod broadcast_routing_logic;
mod consistent_hash;
mod consistent_hash_key;
mod consistent_hash_mapping;
mod consistent_hashable;
mod consistent_hashable_envelope;
mod consistent_hashing_routing_logic;
mod consistent_routee;
mod custom_routee;
mod default_optimal_size_exploring_resizer;
mod get_routees;
mod held_messages;
mod murmur_hash;
mod optimal_size_exploring_resizer;
mod random_routing_logic;
mod remove_routee;
mod resizable_pool;
mod resize;
mod resize_record;
mod resizer;
mod round_robin_routing_logic;
mod routed_endpoint;
mod routee;
mod routees;
mod router;
mod routing_logic;
mod scatter_gather_first_completed_routing_logic;
mod scatter_gather_reply;
mod scatter_gather_request;
mod scatter_gather_routees;
mod smallest_mailbox_routing_logic;
mod tail_chopping_reply;
mod tail_chopping_request;
mod tail_chopping_routees;
mod tail_chopping_routing_logic;
mod tail_chopping_state;
mod timeout_exception;
mod under_utilization_streak;

pub use add_routee::AddRoutee;
pub use adjust_pool_size::AdjustPoolSize;
pub use ask_timeout_exception::AskTimeoutException;
pub use balancing_routing_logic::BalancingRoutingLogic;
pub use broadcast_envelope::Broadcast;
pub use broadcast_routing_logic::BroadcastRoutingLogic;
pub use consistent_hash::ConsistentHash;
pub use consistent_hash_key::ConsistentHashKey;
pub use consistent_hash_mapping::ConsistentHashMapping;
pub use consistent_hashable::ConsistentHashable;
pub use consistent_hashable_envelope::ConsistentHashableEnvelope;
pub use consistent_hashing_routing_logic::ConsistentHashingRoutingLogic;
pub(crate) use consistent_routee::ConsistentRoutee;
pub use custom_routee::CustomRoutee;
pub use default_optimal_size_exploring_resizer::DefaultOptimalSizeExploringResizer;
pub use get_routees::GetRoutees;
pub(crate) use held_messages::HeldMessages;
pub use murmur_hash::MurmurHash;
pub use optimal_size_exploring_resizer::OptimalSizeExploringResizer;
pub use random_routing_logic::RandomRoutingLogic;
pub use remove_routee::RemoveRoutee;
pub(crate) use resizable_pool::ResizablePool;
pub(crate) use resize::Resize;
pub use resize_record::ResizeRecord;
pub use resizer::Resizer;
pub use round_robin_routing_logic::RoundRobinRoutingLogic;
pub(crate) use routed_endpoint::RoutedEndpoint;
pub use routee::Routee;
pub use routees::Routees;
pub use router::Router;
pub use routing_logic::RoutingLogic;
pub use scatter_gather_first_completed_routing_logic::ScatterGatherFirstCompletedRoutingLogic;
pub(crate) use scatter_gather_reply::ScatterGatherReply;
pub(crate) use scatter_gather_request::ScatterGatherRequest;
pub(crate) use scatter_gather_routees::ScatterGatherRoutees;
pub use smallest_mailbox_routing_logic::SmallestMailboxRoutingLogic;
pub(crate) use tail_chopping_reply::TailChoppingReply;
pub(crate) use tail_chopping_request::TailChoppingRequest;
pub(crate) use tail_chopping_routees::TailChoppingRoutees;
pub use tail_chopping_routing_logic::TailChoppingRoutingLogic;
pub(crate) use tail_chopping_state::TailChoppingState;
pub use timeout_exception::TimeoutException;
pub use under_utilization_streak::UnderUtilizationStreak;
