// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Phases and command gating of a persistence effector, which is an original design of this project.
//!
//! [`EventsourcedMode`] and [`StashOverflowStrategy`] are the exceptions: they follow the classic
//! persistent actor of Apache Pekko v2.0.0 (`Eventsourced.scala:38-51,222-235,834-993`).

mod command_decision;
mod effector_event;
mod effector_phase;
mod eventsourced_mode;
mod stash_overflow_strategy;

#[cfg(test)]
#[path = "effector_test.rs"]
mod tests;

pub use command_decision::CommandDecision;
pub use effector_event::EffectorEvent;
pub use effector_phase::EffectorPhase;
pub use eventsourced_mode::EventsourcedMode;
pub use stash_overflow_strategy::StashOverflowStrategy;
