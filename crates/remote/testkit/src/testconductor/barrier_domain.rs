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

//! The decisions of the barrier coordinator and of the startup of the controller, without actors
//! (`Conductor.scala:483-502,548-692`).
//!
//! The coordinator keeps the clients, whose number has no limit. The decisions only need to know how
//! many there are, and what the client of a message is to them.

mod barrier_effect;
mod barrier_input;
mod barrier_machine;
mod barrier_phase;
mod barrier_transition;
mod coordination_fault;
mod startup_gate;
mod startup_outcome;

pub(super) use barrier_effect::BarrierEffect;
pub(super) use barrier_input::BarrierInput;
pub(super) use barrier_machine::BarrierMachine;
pub(super) use barrier_phase::BarrierPhase;
pub(super) use barrier_transition::BarrierTransition;
pub(super) use coordination_fault::CoordinationFault;
pub(super) use startup_gate::StartupGate;
pub(super) use startup_outcome::StartupOutcome;

#[cfg(test)]
#[path = "barrier_domain_test.rs"]
mod tests;
