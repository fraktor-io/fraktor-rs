// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal supervision interceptors and pure decision functions.

mod child_failure_decision;
mod failure_matcher;
mod restart_supervisor;
mod restart_supervisor_error;
mod resume_supervisor;
mod stashed_input;
mod stop_supervisor;
mod supervisor_decision;
mod supervisor_signal;
mod typed_actor_failed_error;

pub(crate) use child_failure_decision::ChildFailureDecision;
pub(crate) use failure_matcher::FailureMatcher;
pub(crate) use restart_supervisor::RestartSupervisor;
pub use restart_supervisor_error::RestartSupervisorError;
pub(crate) use resume_supervisor::ResumeSupervisor;
pub(crate) use stashed_input::StashedInput;
pub(crate) use stop_supervisor::StopSupervisor;
pub(crate) use supervisor_decision::SupervisorDecision;
pub use supervisor_signal::SupervisorSignal;
pub(crate) use typed_actor_failed_error::TypedActorFailedError;
