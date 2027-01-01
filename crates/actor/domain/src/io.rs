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

//! The judgments on the shared parts of the I/O extensions: buffers, capacity, registrations, socket options and TCP.

mod buffer_pool_state;
mod buffer_return;
mod buffer_source;
mod capacity_verdict;
mod channel_interest;
mod channel_phase;
mod channel_slot;
mod connect_wait;
pub mod host;
mod inet_option_kind;
mod interest_wait;
mod readiness;
mod ready_answer;
mod selector_capacity;
mod selector_requests;
mod socket_buffer_size;
mod socket_option_kind;
mod socket_option_phase;
pub mod tcp;
pub mod udp;

pub use buffer_pool_state::BufferPoolState;
pub use buffer_return::BufferReturn;
pub use buffer_source::BufferSource;
pub use capacity_verdict::CapacityVerdict;
pub use channel_interest::ChannelInterest;
pub use channel_phase::ChannelPhase;
pub use channel_slot::ChannelSlot;
pub use connect_wait::ConnectWait;
pub use inet_option_kind::InetOptionKind;
pub use interest_wait::InterestWait;
pub use readiness::Readiness;
pub use ready_answer::ReadyAnswer;
pub use selector_capacity::SelectorCapacity;
pub use selector_requests::SelectorRequests;
pub use socket_buffer_size::socket_buffer_size;
pub use socket_option_kind::SocketOptionKind;
pub use socket_option_phase::SocketOptionPhase;
