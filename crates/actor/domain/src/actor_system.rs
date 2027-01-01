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

//! Side-effect-free judgments on what runs an actor system.
//!
//! Which runtime a new system starts on, whether its schedulers have threads, and
//! who finishes a system that its owner drops.

mod caller_context;
mod payload_verdict;
mod runtime_choice;
mod scheduler_thread_decision;
mod scheduler_thread_input;
mod system_drop_decision;
mod system_drop_input;
mod system_runner;
mod termination_state;

#[cfg(test)]
mod caller_context_test;
#[cfg(test)]
mod runtime_choice_test;
#[cfg(test)]
mod scheduler_thread_decision_test;
#[cfg(test)]
mod system_drop_decision_test;
#[cfg(test)]
mod system_runner_test;

pub use caller_context::CallerContext;
pub use payload_verdict::PayloadVerdict;
pub use runtime_choice::RuntimeChoice;
pub use scheduler_thread_decision::SchedulerThreadDecision;
pub use scheduler_thread_input::SchedulerThreadInput;
pub use system_drop_decision::SystemDropDecision;
pub use system_drop_input::SystemDropInput;
pub use system_runner::SystemRunner;
pub use termination_state::TerminationState;
