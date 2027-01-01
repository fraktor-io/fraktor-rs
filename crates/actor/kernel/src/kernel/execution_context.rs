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

//! Execution contexts that wrap another context, ported from
//! `org.apache.pekko.util`, and the ways of a task to an execution context.

mod detour;
mod hand_over;
mod panic_report;
mod pending_work;
mod serialized_suspendable_execution_context;
mod submission;
mod task_report_panic;

pub use detour::Detour;
pub(crate) use hand_over::{offer, Offer};
pub(crate) use panic_report::{report_panic_of, run_past};
pub(crate) use pending_work::PendingWork;
pub use serialized_suspendable_execution_context::SerializedSuspendableExecutionContext;
pub(crate) use submission::{submit, SubmitFailure};
pub(crate) use task_report_panic::TaskReportPanic;
