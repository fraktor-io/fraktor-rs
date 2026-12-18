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

//! The classic backoff supervisor.
//!
//! Mirrors `org.apache.pekko.pattern.BackoffSupervisor`, `BackoffOpts` and the
//! `org.apache.pekko.pattern.internal` backoff supervisors that restart a child
//! actor with an exponentially growing delay.

mod backoff_core;
mod on_failure_options;
mod on_restart_supervisor;
mod on_stop_options;
mod on_stop_supervisor;
mod options;
mod opts;
mod reset_policy;
mod reset_restart_count;
mod restart_bridge;
mod start_child;
mod supervisor;

pub(crate) use backoff_core::BackoffCore;
pub use on_failure_options::BackoffOnFailureOptions;
pub(crate) use on_restart_supervisor::BackoffOnRestartSupervisor;
pub use on_stop_options::BackoffOnStopOptions;
pub(crate) use on_stop_supervisor::{BackoffOnStopSupervisor, FinalStopPredicate};
pub use options::BackoffOptions;
pub use opts::BackoffOpts;
pub(crate) use reset_policy::BackoffResetPolicy;
pub(crate) use reset_restart_count::ResetRestartCount;
pub(crate) use restart_bridge::BackoffRestartBridge;
pub(crate) use start_child::StartChild;
pub use supervisor::BackoffSupervisor;
