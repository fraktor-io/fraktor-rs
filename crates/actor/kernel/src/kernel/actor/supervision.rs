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

//! What a parent does with a child that fails.

mod actor_error;
mod actor_kind;
mod cause_read_busy;
mod death_pact_error;
#[cfg(all(test, feature = "test-support"))]
mod death_pact_supervision_mbt_test;
mod describing_catcher;
mod directive;
mod error_cause;
mod failure_cause;
mod failure_descriptions;
mod failure_kind;
#[cfg(test)]
mod guardian_strategy_mbt_test;
mod guardian_supervisor_strategy;
mod hook_outcome;
mod into_callback_result;
mod no_stack_trace;
mod restart_limit;
mod restart_window;
mod stack_trace_element;
mod supervision_context;
mod supervisor_strategy;
mod throwable;

pub use actor_error::ActorError;
pub use actor_kind::ActorKind;
pub use cause_read_busy::CauseReadBusy;
pub use death_pact_error::DeathPactError;
pub(crate) use describing_catcher::DescribingCatcher;
pub use directive::Directive;
pub(crate) use error_cause::{ErrorCause, HeldValue};
pub(crate) use failure_cause::CauseLink;
pub use failure_cause::FailureCause;
pub use failure_descriptions::FailureDescriptions;
pub use failure_kind::FailureKind;
pub use guardian_supervisor_strategy::GuardianSupervisorStrategy;
pub(crate) use hook_outcome::{run_actor_hook, ActorHookFailure, HookOutcome};
pub use into_callback_result::IntoCallbackResult;
pub use no_stack_trace::NoStackTrace;
pub use restart_limit::RestartLimit;
pub use restart_window::RestartWindow;
pub use stack_trace_element::StackTraceElement;
pub use supervision_context::SupervisionContext;
pub use supervisor_strategy::SupervisorStrategy;
pub use throwable::Throwable;
