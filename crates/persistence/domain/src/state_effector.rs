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

//! Lifecycle, revisions and command admission of an aggregate that keeps one durable state
//! (`DurableStateBehaviorImpl.scala:103-179`, `Running.scala:99-387`).

mod state_command_admit;
mod state_effector_event;
mod state_effector_machine;
mod state_effector_phase;
mod state_effector_step;

#[cfg(test)]
#[path = "state_effector_test.rs"]
mod tests;

pub use state_command_admit::StateCommandAdmit;
pub use state_effector_event::StateEffectorEvent;
pub use state_effector_machine::StateEffectorMachine;
pub use state_effector_phase::StateEffectorPhase;
pub use state_effector_step::StateEffectorStep;
