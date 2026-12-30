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

//! Pure stage lifecycle shutdown counter and cancellation strategy resolution (#1884).

mod added_follow_ups;
mod cancel_cause_kind;
mod cancellation_strategy_kind;
mod delayed_cancellation;
mod emitting_lifecycle_state;
mod first_element_gate;
mod follow_ups_tail;
mod iterator_completion;
mod shutdown_counter;
mod stage_outcome;
mod take_while_step;

#[cfg(test)]
#[path = "lifecycle_test.rs"]
mod tests;

pub use added_follow_ups::AddedFollowUps;
pub use cancel_cause_kind::CancelCauseKind;
pub use cancellation_strategy_kind::CancellationStrategyKind;
pub use delayed_cancellation::DelayedCancellation;
pub use emitting_lifecycle_state::EmittingLifecycleState;
pub use first_element_gate::FirstElementGate;
pub use follow_ups_tail::FollowUpsTail;
pub use iterator_completion::IteratorCompletion;
pub use shutdown_counter::ShutdownCounter;
pub use stage_outcome::StageOutcome;
pub use take_while_step::TakeWhileStep;
