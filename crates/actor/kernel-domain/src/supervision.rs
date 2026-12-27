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

//! The judgments a parent makes about a child that fails.

mod hook_outcome_resolution;
mod initialization_wrapper_kind;
mod logged_cause;
mod restart_history;
mod retry_limit;
mod strategy_selection;
mod strategy_selection_input;
mod supervision_directive;
mod supervision_failure_kind;
mod supervision_policy;

pub use hook_outcome_resolution::HookOutcomeResolution;
pub use initialization_wrapper_kind::InitializationWrapperKind;
pub use logged_cause::LoggedCause;
pub use restart_history::RestartHistory;
pub use retry_limit::RetryLimit;
pub use strategy_selection::StrategySelection;
pub use strategy_selection_input::StrategySelectionInput;
pub use supervision_directive::SupervisionDirective;
pub use supervision_failure_kind::SupervisionFailureKind;
pub use supervision_policy::SupervisionPolicy;
