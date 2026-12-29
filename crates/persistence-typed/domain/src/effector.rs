// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Lifecycle phases and the full command stash of a typed persistence effector.
//!
//! The effector is an original design of this project. The phases and the overflow choices behave as
//! those of Apache Pekko v2.0.0 (`ReplayingEvents.scala:228-236`, `Running.scala:731-765`,
//! `StashManagement.scala:43-72`).

mod effector_lifecycle;
mod effector_sequence_numbers;
mod stash_overflow_strategy;
mod typed_stash_overflow_outcome;
mod typed_stash_overflow_strategy;
mod unknown_typed_stash_strategy;

#[cfg(test)]
#[path = "effector_test.rs"]
mod tests;

pub use effector_lifecycle::EffectorLifecycle;
pub use effector_sequence_numbers::EffectorSequenceNumbers;
pub use stash_overflow_strategy::StashOverflowStrategy;
pub use typed_stash_overflow_outcome::{decide_typed_stash_overflow, TypedStashOverflowOutcome};
pub use typed_stash_overflow_strategy::TypedStashOverflowStrategy;
pub use unknown_typed_stash_strategy::UnknownTypedStashStrategy;
