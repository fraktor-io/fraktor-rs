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

//! The judgments on UDP: the settings, the reads of one batch, and the part of a datagram that a buffer carries.

mod datagram_buffer;
mod receive_budget;
mod send_attempt;
mod send_offer;
mod send_slot;
mod udp_limits;
mod udp_limits_config;
mod udp_setting;

pub use datagram_buffer::DatagramBuffer;
pub use receive_budget::ReceiveBudget;
pub use send_attempt::SendAttempt;
pub use send_offer::SendOffer;
pub use send_slot::SendSlot;
pub use udp_limits::UdpLimits;
pub use udp_limits_config::UdpLimitsConfig;
pub use udp_setting::UdpSetting;
