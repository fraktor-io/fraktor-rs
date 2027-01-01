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

//! Pure traversal materialized-value stack deltas, island slot tracking (#1888), and the order in which ports
//! get their connections.

mod assigned_port;
mod bidi_atop_identity;
mod bidi_atop_strategy;
mod island_choice;
mod island_cursor;
mod island_phase;
mod keep_kind;
mod keep_plan;
mod mat_op_kind;
mod mat_stack_delta;
mod port_assignment;
mod source_finder;
mod source_stage_kind;
mod via_identity;
mod via_strategy;
mod wire_locality;

#[cfg(test)]
#[path = "traversal_test.rs"]
mod tests;

pub use assigned_port::AssignedPort;
pub use bidi_atop_identity::BidiAtopIdentity;
pub use bidi_atop_strategy::BidiAtopStrategy;
pub use island_choice::IslandChoice;
pub use island_cursor::IslandCursor;
pub use island_phase::IslandPhase;
pub use keep_kind::KeepKind;
pub use keep_plan::KeepPlan;
pub use mat_op_kind::MatOpKind;
pub use mat_stack_delta::MatStackDelta;
pub use port_assignment::PortAssignment;
pub use source_finder::SourceFinder;
pub use source_stage_kind::SourceStageKind;
pub use via_identity::ViaIdentity;
pub use via_strategy::ViaStrategy;
pub use wire_locality::WireLocality;
