// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Lifecycle, revisions and command admission of an aggregate that keeps one durable state.
//!
//! The state machine is an original design of this project. What an aggregate observes of it is
//! compatible with Apache Pekko v2.0.0 (`DurableStateBehaviorImpl.scala:103-179`,
//! `Running.scala:99-387`).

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
