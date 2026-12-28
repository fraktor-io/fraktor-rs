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

//! Pure execution-budget and chase-limit accounting for `GraphInterpreter` (#1886).

mod cell_reuse;
mod chase_budget;
mod driver_resume_decision;
mod event_budget;
mod shell_event_budget;
mod stage_panic_decision;
mod stage_panic_moment;
mod stage_panic_verdict;

#[cfg(test)]
#[path = "interpreter_test.rs"]
mod tests;

pub use cell_reuse::CellReuse;
pub use chase_budget::ChaseBudget;
pub use driver_resume_decision::DriverResumeDecision;
pub use event_budget::EventBudget;
pub use shell_event_budget::ShellEventBudget;
pub use stage_panic_decision::StagePanicDecision;
pub use stage_panic_moment::StagePanicMoment;
pub use stage_panic_verdict::StagePanicVerdict;
