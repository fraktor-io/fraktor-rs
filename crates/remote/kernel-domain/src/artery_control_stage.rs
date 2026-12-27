// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Control-stream choices for Artery junctions and system-message delivery.

#[cfg(test)]
#[path = "artery_control_stage_test.rs"]
mod tests;

mod control_priority_decision;
mod delivery_deadline;
mod inbound_control_action;
mod inbound_control_route;
mod incarnation_decision;
mod incarnation_step;
mod outbound_control_pick;
mod unsequenced_decision;
mod unsequenced_route;

pub use control_priority_decision::next_outbound_slot;
pub use delivery_deadline::delivery_expired;
pub use inbound_control_action::InboundControlAction;
pub use inbound_control_route::route_inbound_control;
pub use incarnation_decision::incarnation_step;
pub use incarnation_step::IncarnationStep;
pub use outbound_control_pick::OutboundControlPick;
pub use unsequenced_decision::route_unsequenced;
pub use unsequenced_route::UnsequencedRoute;
